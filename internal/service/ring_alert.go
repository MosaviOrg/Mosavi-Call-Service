package service

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// The callee device was "not alerted" of an incoming call:
//
// When the iOS CallKit report is filtered by the system because of do-not-disturb / Focus (CXErrorCodeIncomingCallError.filteredByDoNotDisturb),
// the incoming call neither rings nor shows on that device, and the callee app reports it through [API-008]. The server only records it per device
// and **does not change the call state**: other devices of the same account may still be ringing normally. When ringing times out (expireRing)
// and **every** device of the callee reported that it was not alerted, the caller's call.end carries calleeNotAlerted: true in its data
// (dataCalleeNotAlerted; only a structured mark, no text and no text key: on seeing the mark the client shows its existing "no answer" text);
// as soon as one device did not report (it may have rung normally, or the device may not report at all, there is no way to know),
// the call simply ends with the plain timeout. The only outlet is the WS call.end: call.end is not sent by offline push (PushServer.WakeOffline),
// and the active snapshot does not contain 1v1 terminal states.
//
// What "every device" means: the server cannot learn which devices the push service actually delivered the incoming-call VoIP to (/pushMessage
// only answers whether it was accepted), so the device directory (DeviceDirectory: the current Switchboard online connections plus the devices with
// a push token registered at the push service) is used instead. It is a **superset** of the devices that received the incoming call, so deciding
// "all reported" against it can only lead to fewer hints, never to a wrong one; when the directory finds nothing or fails, no hint is given.
//
// Two restrictions keep strangers from calling someone repeatedly to probe whether they turned on do-not-disturb:
//   - Only between friends: this service has no access to the friend relation, so the **callee client** decides and sends callerFriend=true with the
//     report; the callee is the protected party, so trusting its claim is safe. alerted=false without it or with false is not recorded,
//     so no hint is ever given for it.
//   - Rate limit: the same caller -> callee pair (per direction) gets the hint at most once within notAlertedHintWindow (default 24h,
//     config.Call.NotAlertedHintWindowSec). The quota is taken (TakeHint) only after the terminal transition in expireRing succeeded and the
//     callee was judged not alerted on every device; a plain timeout or a call without reports takes none. When rate-limited the call ends with the
//     plain timeout, with no difference at all on the callee side.

// RingAlertStore records the callee devices of a call that were "not alerted" (bare device IDs, lower case), and the caller -> callee hint quota.
type RingAlertStore interface {
	// MarkNotAlerted records devices that were not alerted.
	MarkNotAlerted(callID string, deviceIDs []string) error
	// ClearNotAlerted retracts an earlier record (the same device later reported success and rang).
	ClearNotAlerted(callID string, deviceIDs []string) error
	// NotAlerted returns the devices that reported not being alerted in this call.
	NotAlerted(callID string) ([]string, error)
	// TakeHint takes the single calleeNotAlerted quota of caller -> callee within window:
	// true = taken now (the hint may be given), false = already given within the window. Per direction and atomic (with several instances racing only one gets it).
	TakeHint(caller, callee string, window time.Duration) (bool, error)
}

const (
	ringNotAlertedKeyFmt = "callsvc:ring-not-alerted:%s"
	// ringNotAlertedHintKeyFmt: <callerPubkey>:<calleePubkey>, direction-sensitive. The value is meaningless; only existence and TTL matter.
	ringNotAlertedHintKeyFmt = "callsvc:ring-not-alerted-hint:%s:%s"
)

// defaultNotAlertedHintWindow is the minimum interval between two calleeNotAlerted marks for the same caller and callee.
const defaultNotAlertedHintWindow = 24 * time.Hour

// redisRingAlertStore reuses the set writes of redisVoipRungStore (add: merge and refresh the TTL).
type redisRingAlertStore struct{ redisVoipRungStore }

// NewRingAlertStore uses the same database as VoipRungStore (the Switchboard Redis), with the TTL voipRungTTL. Nil when Redis is not configured (nothing is recorded).
func NewRingAlertStore(r *infra.SwitchboardRedis) RingAlertStore {
	if r == nil || r.Client == nil {
		return nil
	}
	return &redisRingAlertStore{redisVoipRungStore{r: r}}
}

func (s *redisRingAlertStore) MarkNotAlerted(callID string, deviceIDs []string) error {
	return s.add(fmt.Sprintf(ringNotAlertedKeyFmt, callID), deviceIDs)
}

func (s *redisRingAlertStore) ClearNotAlerted(callID string, deviceIDs []string) error {
	if len(deviceIDs) == 0 {
		return nil
	}
	members := make([]interface{}, len(deviceIDs))
	for i, v := range deviceIDs {
		members[i] = v
	}
	return s.r.Client.SRem(fmt.Sprintf(ringNotAlertedKeyFmt, callID), members...).Err()
}

func (s *redisRingAlertStore) NotAlerted(callID string) ([]string, error) {
	return s.r.Client.SMembers(fmt.Sprintf(ringNotAlertedKeyFmt, callID)).Result()
}

// TakeHint uses SET NX EX: the key is written with an expiry only if it does not exist, so one command takes the quota and only one of several racing instances succeeds.
// A window <= 0 is an error and nothing is written (in go-redis v6 an expiry of 0 for SetNX means never expire, which would lock the pair forever).
func (s *redisRingAlertStore) TakeHint(caller, callee string, window time.Duration) (bool, error) {
	if window <= 0 {
		return false, fmt.Errorf("invalid not-alerted hint window %v", window)
	}
	return s.r.Client.SetNX(fmt.Sprintf(ringNotAlertedHintKeyFmt, caller, callee), "1", window).Result()
}

// ReportRingStatus [API-008]: a callee device reports whether the incoming call of this call alerted the user on that device. Recorded only:
// no state change and no event.
//
// Only reports from the callee of a 1v1 call that is still RINGING are accepted; everything else is CALL_STATE_INVALID (the client only logs it and does not retry).
// The device comes from the authentication context (Device-Id), never from the request body. alerted=true retracts an earlier "not alerted"
// of that device (callerFriend is ignored). alerted=false is recorded only when callerFriend is true (the callee client judged the caller to be a friend);
// absent (nil) / false only writes an info log and records nothing, with the same response as a recorded one, so this call gives the caller no hint
// (see the file header).
// reason goes into the logs only, as one of the known labels (ringReasonLabel); its length is limited by the binding of
// req.PostRingStatusParams.
func (s *Service) ReportRingStatus(ctx *apicontext.ApiContext, actor Actor, callID string, alerted bool, callerFriend *bool, reason string) (*Result, *xerror.BizError) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", callID))
	reason = ringReasonLabel(reason)
	c, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		if !errors.Is(err, repo.ErrNotFound) {
			// Answered like a missing call (unchanged); the read failure itself is logged here.
			logger.Warnf("[Call] ring status: reading the call failed, answered as not found: %s", log.SafeErr(err))
		}
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not found")
	}
	if c.CallType != call.CallTypeOneToOne || c.CalleePubkey != actor.Pubkey {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "not the callee of a 1v1 call").WithCall(c)
	}
	if c.State != call.StateRinging {
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call not ringing").WithCall(c)
	}
	device := deviceUUID(actor.DeviceID)
	if device == "" {
		return nil, xerror.Errf(xerror.CodeInvalidParam, "missing Device-Id")
	}
	if !alerted && (callerFriend == nil || !*callerFriend) {
		logger.Infof("[Call] ring status not recorded (caller not a friend per callee) callerFriend=%s reason=%s device=%s",
			boolFlag(callerFriend), reason, logmask.Pubkey(device))
		return newResultOrInternal(map[string]any{})
	}
	if s.ringAlerts == nil {
		// Only without Redis (unit tests): redisconfig.host is required, so a deployment always has the store.
		logger.Debugf("[Call] ring status not recorded (store not configured) alerted=%t reason=%s", alerted, reason)
		return newResultOrInternal(map[string]any{})
	}
	if alerted {
		err = s.ringAlerts.ClearNotAlerted(callID, []string{device})
	} else {
		err = s.ringAlerts.MarkNotAlerted(callID, []string{device})
	}
	if err != nil {
		// A failed write only affects the caller's hint (it falls back to the plain timeout); the client is not asked to retry.
		logger.Warnf("[Call] ring status record failed alerted=%t reason=%s: %s", alerted, reason, log.SafeErr(err))
		return newResultOrInternal(map[string]any{})
	}
	logger.Infof("[Call] ring status recorded alerted=%t reason=%s device=%s", alerted, reason, logmask.Pubkey(device))
	return newResultOrInternal(map[string]any{})
}

// ringReasons are the reason values of [API-008] that are logged as they are; anything else is logged as "other" (the
// value is free text from the request body and is not logged).
var ringReasons = map[string]bool{"filtered": true, "dnd": true, "focus": true, "silenced": true}

// ringReasonLabel is the form of a ring status reason that may be logged: a known value, "none" or "other".
func ringReasonLabel(reason string) string {
	r := strings.ToLower(strings.TrimSpace(reason))
	switch {
	case r == "":
		return "none"
	case ringReasons[r]:
		return r
	default:
		return "other"
	}
}

// takeNotAlertedHint is called once expireRing moved the 1v1 call to MISSED and calleeNotAlerted is true, and takes the single hint quota of this
// caller -> callee pair within notAlertedHintWindow. Only when it is taken is the hint given; already taken / read-write failures give no hint (only fewer hints).
// Inside the transaction holding the row lock it makes a single Redis SET NX (milliseconds); if the commit then fails the quota is wasted once, which again only means fewer hints.
func (s *Service) takeNotAlertedHint(ctx *apicontext.ApiContext, c *call.Call) bool {
	if s.ringAlerts == nil {
		return false
	}
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", c.CallID))
	ok, err := s.ringAlerts.TakeHint(c.CallerPubkey, c.CalleePubkey, s.notAlertedHintWindow)
	if err != nil {
		logger.Warnf("[Scanner] callee not-alerted hint quota failed, caller gets the plain timeout: %s", log.SafeErr(err))
		return false
	}
	if !ok {
		logger.Infof("[Scanner] callee not-alerted hint rate-limited (window=%v), caller gets the plain timeout", s.notAlertedHintWindow)
	}
	return ok
}

// boolFlag turns an optional boolean into a literal for the logs, telling absent apart from false.
func boolFlag(b *bool) string {
	if b == nil {
		return "absent"
	}
	if *b {
		return "true"
	}
	return "false"
}

// calleeNotAlerted: when ringing timed out, whether **every** device of the callee reported not being alerted (see the file header; reports
// from non-friends are never recorded). Called outside the expireRing transaction (the device directory makes an HTTP call); reports arriving after
// the decision are not counted, which only means fewer hints.
func (s *Service) calleeNotAlerted(ctx *apicontext.ApiContext, callID string) bool {
	if s.ringAlerts == nil {
		return false
	}
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", callID))
	reported, err := s.ringAlerts.NotAlerted(callID)
	if err != nil {
		logger.Warnf("[Scanner] ring status lookup failed, caller gets the plain timeout: %s", log.SafeErr(err))
		return false
	}
	if len(reported) == 0 {
		return false
	}
	c, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		if !errors.Is(err, repo.ErrNotFound) {
			logger.Warnf("[Scanner] callee not-alerted: reading the call failed, plain timeout: %s", log.SafeErr(err))
		}
		return false
	}
	if c.CallType != call.CallTypeOneToOne || c.State != call.StateRinging {
		return false
	}
	if s.devices == nil {
		logger.Debugf("[Scanner] callee not-alerted reports=%d but no device directory, plain timeout", len(reported))
		return false
	}
	devs, err := s.devices.Devices(ctx, []string{c.CalleePubkey})
	if err != nil {
		// A dependency failure with a fallback (the caller gets the plain timeout).
		logger.Warnf("[Scanner] callee not-alerted reports=%d but device lookup failed, plain timeout: %s", len(reported), log.SafeErr(err))
		return false
	}
	all := devs[c.CalleePubkey]
	got := make(map[string]bool, len(reported))
	for _, d := range reported {
		got[strings.ToLower(strings.TrimSpace(d))] = true
	}
	missing := 0
	for _, d := range all {
		if !got[strings.ToLower(strings.TrimSpace(d.DeviceID))] {
			missing++
		}
	}
	ok := len(all) > 0 && missing == 0
	// After allNotAlerted=true the rate limit (takeNotAlertedHint) still has to pass before the caller actually gets the calleeNotAlerted mark.
	logger.Infof("[Scanner] callee not-alerted reports=%d devices=%d unreported=%d -> allNotAlerted=%t",
		len(reported), len(all), missing, ok)
	return ok
}
