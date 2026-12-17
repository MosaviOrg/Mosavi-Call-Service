package service

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/request"
)

// Offline wake-up channel (Push-001/002 of the push-events document): targets that are not online in the ws-gateway registry
// are woken through the Moss push-api with APNs VoIP / FCM. It complements rather than excludes WS: the online decision has a race,
// so the same stateVersion may arrive over both channels, and the client deduplicates by version.
//
// The two flows use **two different endpoints** of the Moss push:
//
//   - Incoming call (Push-001) -> POST /pushMessage, msgType=7 + non-empty voipData. This is the only
//     ringing pipeline of Moss: a DM goes to the high-priority voip-q (task_type=voip), and a group goes to the CallKit
//     bucket of the group worker; iOS gets APNs VoIP and Android gets FCM, so both can be woken.
//   - Cancel (Push-002) -> POST /cancelCall (task_type=voip_cancel). An incoming call must not be sent
//     here: that pipeline only "finds VoIP tokens and sends a cancel", and there is no corresponding
//     ringing path on the Moss side.

const (
	pushMsgTypeCall = 7 // call-type message (fixed value in the existing format)

	// The outer chatType of /cancelCall is a delivery channel marker (4 = CancelCall);
	// the chatType of /pushMessage is the **real conversation type** and decides the Moss-side routing:
	// 1 = DM (high-priority voip-q), 2 = group (CallKit bucket of the group worker).
	pushChatTypeVoipCancel = 4
	pushChatTypeDM         = 1
	pushChatTypeGroup      = 2

	// The device granularity of pushVoipTarget.
	pushTargetAllDevice   = "allDevice"
	pushTargetMainDevice  = "mainDevice"
	pushTargetOtherDevice = "otherDevice"

	// voipData.type takes the contract that is implemented across the whole Moss / client chain:
	// ringing = CALL_INITIATED, cancel = CALL_CANCEL. A self-invented
	// CALL_INCOMING / CALL_END was never implemented by any layer
	// and is abandoned.
	pushVoipTypeInitiated = "CALL_INITIATED"
	pushVoipTypeCancel    = "CALL_CANCEL"

	// pushDisplayName is the fallback for the groupName of a group /pushMessage: when the client did not report a group name (older versions)
	// it must not be sent empty, because Moss pushmessage.handleGroup skips the push directly for an empty groupName (still answering 200).
	// It is also the fallback username of a DM missed-call notice (see pushDMUsername).
	pushDisplayName    = "mosavi"
	pushDefaultTimeout = 5 * time.Second
)

// pushVoipData is the CallKit payload; uuid must be a valid UUID (iOS hands it straight to CallKit).
type pushVoipData struct {
	UUID   string `json:"uuid"`
	Handle string `json:"handle"`
	Type   string `json:"type"`
}

// The request bodies. The existing structure has no omitempty and empty fields are still sent (the Moss side may depend on their presence).
//
// ⚠️ The business payload CallSnapshot goes through **extra (a JSON string)** and not through a data object: the request structs of both Moss
// controllers have no data field, so an object is dropped at the entry when deserializing; extra
// is the only string channel passed through unchanged along the whole chain (controller -> worker -> APNs/FCM payload).
// The ideal form "the data object reuses the same parsing" would need a field added on the Moss side.

// pushMessageBody is the msgType=7 request body of /pushMessage (the call subset of Moss pushmessage.pushMessageRequest).
// groupName is required in the group scenario: the Moss side silently skips the push when groupName is empty.
type pushMessageBody struct {
	MsgType    int      `json:"msgType"`
	ChatType   int      `json:"chatType"`
	ChatId     string   `json:"chatId"`
	Username   string   `json:"username"`
	GroupName  string   `json:"groupName"`
	Content    string   `json:"content"`
	EventId    string   `json:"eventId"`
	ShouldRing bool     `json:"shouldRing"`
	Members    []string `json:"members"`
	VoipData   string   `json:"voipData"`
	Extra      string   `json:"extra"`
	// Incoming calls are filtered per device, on the same basis as /cancelCall: otherDevice excludes the devices on which the recipient is online right now.
	PushVoipTarget   string   `json:"pushVoipTarget"`
	OperateDeviceIDS []string `json:"operateDeviceIDS"`
}

// pushGroupMessage / pushDMMessage are the /cancelCall request bodies (Moss cancelcall.cancelCallRequest).
type pushGroupMessage struct {
	MsgType          int      `json:"msgType"`
	ChatId           string   `json:"chatId"`
	ChatType         int      `json:"chatType"`
	UserName         string   `json:"username"`
	GroupName        string   `json:"groupName"`
	Content          string   `json:"content"`
	EventId          string   `json:"eventId"`
	Members          []string `json:"members"`
	ShouldRing       bool     `json:"shouldRing"`
	Extra            string   `json:"extra"`
	VoipData         string   `json:"voipData"`
	PushVoipTarget   string   `json:"pushVoipTarget"`
	OperateDeviceIDS []string `json:"operateDeviceIDS"`
}

type pushDMMessage struct {
	MsgType          int      `json:"msgType"`
	ChatId           string   `json:"chatId"`
	ChatType         int      `json:"chatType"`
	UserName         string   `json:"username"`
	Content          string   `json:"content"`
	EventId          string   `json:"eventId"`
	ShouldRing       bool     `json:"shouldRing"`
	Extra            string   `json:"extra"`
	VoipData         string   `json:"voipData"`
	PushVoipTarget   string   `json:"pushVoipTarget"`
	OperateDeviceIDS []string `json:"operateDeviceIDS"`
}

// PushServer is the offline wake-up adapter.
type PushServer struct {
	config config.Env
	http   *http.Client
	// rung records the people who "actually received the incoming-call VoIP (Push-001) of this call"; the cancel is pushed only to them. nil = no filtering (unit tests).
	rung VoipRungStore
	// routes looks up the connections of a recipient on Switchboard right now: the cancel is not pushed to online devices (they wrap up through the WS call.end).
	// nil = no exclusion by online status (unit tests / Switchboard not connected).
	routes DeviceRouteSource
	// devices looks up all devices of a recipient that have registered push tokens (/queryDevices of the push service), used to decide
	// "all VoIP devices are online", so nothing is sent to that person at all. The default is p itself; when not configured / failed it is sent as usual (the Moss side filters by the exclusion list).
	devices pushDeviceSource
	// uas looks up the UA of online connections and is used only when moss.PushIOSAlwaysVoip is on to decide iOS devices (push_ios_voip.go). nil = rely only on /queryDevices.
	uas deviceUASource
}

func NewPushServer(cfg config.Env, rung VoipRungStore, routes *SwitchboardClient) *PushServer {
	timeout := pushDefaultTimeout
	if s := cfg.Moss.TimeoutSec; s > 0 {
		timeout = time.Duration(s) * time.Second
	}
	p := &PushServer{config: cfg, http: &http.Client{Timeout: timeout}, rung: rung}
	if routes != nil { // avoid putting a nil pointer into a non-nil interface
		p.routes = routes
		p.uas = routes
	}
	p.devices = p
	return p
}

// pushMessagePath is the request path of the incoming-call (Push-001) and missed-call (Push-003) notifications: moss.PushInternalMessagePath
// (the server-side entry point of the push service, for example /internal/pushMessage) when configured, otherwise PushMessagePath.
// Both entry points take the same request body; the push service may treat the server-side one differently (for example letting incoming calls
// through do-not-disturb, which it cannot trust a public, client-reachable entry point with).
func (p *PushServer) pushMessagePath() string {
	if s := strings.TrimSpace(p.config.Moss.PushInternalMessagePath); s != "" {
		return s
	}
	return p.config.Moss.PushMessagePath
}

// enabled looks only at the push service base URL; the paths of the two flows are checked separately in pushIncoming / pushEnd
// (an incoming call goes through PushMessagePath and a cancel through PushCancelVoipPath; whichever is missing stops, without dragging the other down).
func (p *PushServer) enabled() bool {
	return strings.TrimSpace(p.config.Moss.PushServiceBaseUrl) != ""
}

// WakeOffline turns offline targets into pushes by event type (the mapping from events to Push in the push-events document).
// The banner (EV-005) does not wake: it has "non-disturbing" semantics, and an offline user can pull the active snapshot the next time the app is in the foreground.
func (p *PushServer) WakeOffline(ctx *apicontext.ApiContext, d Delivery, offline []string) {
	if len(offline) == 0 || !p.enabled() {
		if len(offline) > 0 {
			log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
				WithFields(log.String("callId", d.Event.CallID)).
				Debugf("[Push] offline targets but push not configured cmd=%s offline=%d", d.Event.Cmd, len(offline))
		}
		return
	}

	// After the events were merged, 1v1 and group share the same set of cmd, and the branches shrink accordingly from four to two:
	// The conversation type is in the payload (chatType), so there is no need to tell it apart by cmd any more.
	switch d.Event.Cmd {
	case CmdIncoming:
		p.pushIncoming(ctx, d, offline)
	case CmdEnd, CmdGroupBanner, CmdToast:
		// Deliberately not pushed: the cancel push for an ending is sent only to people who are still ringing, given precisely by the sender with CmdRingCancel
		// (PushRingCancel); pushing by offline status would reach iOS devices that already declined / accepted and bring the incoming-call UI up again.
		// Deliberately not pushed: the banner has "non-disturbing" semantics; the recipient of a toast is in a call, so WS is necessarily online.
	}
}

// isGroupEvent reads the conversation type from the payload (chatType: 1 = 1v1, 2 = group chat).
//
// ⚠️ Do not confuse it with the outer chatType of Push: that one is the **delivery channel marker**, which is always 4 for call pushes
// and has nothing to do with 1v1 / group.
func isGroupEvent(d Delivery) bool {
	v, _ := d.Event.Data["chatType"].(int)
	return v == 2
}

// pushIncoming wakes for an incoming call / group invitation (Push-001): POST /pushMessage, msgType=7 + voipData.
// Moss routes by it: a DM goes to the high-priority voip-q (APNs VoIP + FCM), and a group goes to the CallKit bucket of the group worker.
func (p *PushServer) pushIncoming(ctx *apicontext.ApiContext, d Delivery, targets []string) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", d.Event.CallID))
	if strings.TrimSpace(p.pushMessagePath()) == "" {
		logger.Debugf("[Push] incoming skipped: PushMessagePath not configured offline=%d", len(targets))
		return
	}
	isGroup := isGroupEvent(d)
	// handle is the identifier of the other party shown on the callee's incoming-call UI: for 1v1 the caller pubkey, for a group the groupId.
	handle := stringField(d.Event.Data, "callerPubkey")
	if isGroup {
		handle = stringField(d.Event.Data, "groupId")
	}
	voip, err := json.Marshal(pushVoipData{
		UUID: d.Event.CallID, Handle: handle, Type: pushVoipTypeInitiated,
	})
	if err != nil {
		logger.Errorf("[Push] marshal voipData failed: %v", err)
		return
	}
	exclude, wsOnly := p.incomingExclusion(ctx, logger, targets)
	delivered := p.postCallMessage(ctx, d, targets, string(voip), true, exclude)
	if p.rung == nil {
		return
	}
	if len(delivered) > 0 {
		if err := p.rung.Mark(d.Event.CallID, delivered); err != nil {
			logger.Warnf("[Push] record voip rung failed (later ring cancel will skip them): %s", log.SafeErr(err))
		}
	}
	if err := p.rung.MarkWSOnly(d.Event.CallID, wsOnly); err != nil {
		logger.Warnf("[Push] record ws-only devices failed (ring cancel may reach them): %s", log.SafeErr(err))
	}
}

// incomingExclusion: incoming calls are split by device: devices on which the recipient is online right now (and which already received the call over WS) are
// excluded from the push, so online devices go only through WS and offline devices only through push. The routes use the same table as the cancel (planRingCancel); when it cannot be queried nothing is excluded:
// better a duplicate than a missed delivery. It returns recipient -> excluded devices, and all excluded devices (which received this call over WS only).
// ponytail: a person whose devices are all online still gets one request, which the push service filters and does not push; if volume grows, skip them in advance by /queryDevices.
// When moss.PushIOSAlwaysVoip is on, online devices that are known to be iOS are not excluded and not recorded as ws-only (push_ios_voip.go).
func (p *PushServer) incomingExclusion(ctx *apicontext.ApiContext, logger *log.ContextLogger, targets []string) (map[string][]string, []string) {
	if p.routes == nil {
		return nil, nil
	}
	onlineBy := make(map[string][]string, len(targets))
	for _, t := range targets {
		routes, err := p.routes.DeviceRoutes(t)
		if err != nil {
			logger.Warnf("[Push] incoming route lookup failed, push all devices pubkey=%s: %s", logmask.Pubkey(t), log.SafeErr(err))
			continue
		}
		if online := onlineDeviceIDs(routes); len(online) > 0 {
			onlineBy[t] = online
		}
	}
	var ios map[string]map[string]bool
	if p.iosAlwaysVoip() && len(onlineBy) > 0 {
		var unknown int
		ios, unknown = p.iosAmong(ctx, logger, onlineBy)
		total := 0
		for _, ids := range onlineBy {
			total += len(ids)
		}
		logger.Infof("[Push] incoming exclusion onlineDevices=%d iosAlwaysVoip=%d osUnknown=%d", total, countDevices(ios), unknown)
	}
	exclude := make(map[string][]string, len(targets))
	var wsOnly []string
	for _, t := range targets {
		if online := withoutDevices(onlineBy[t], ios[t]); len(online) > 0 {
			exclude[t] = online
			wsOnly = mergeDeviceIDs(wsOnly, online)
		}
	}
	return exclude, wsOnly
}

// postCallMessage sends the /pushMessage call payload: an incoming call (Push-001) and a missed-call notice (Push-003) are **the same payload**,
// differing only in voipData and shouldRing: a msgType=7 with voipData goes into the Moss VoIP pipeline (ringing / CallKit),
// and one without it goes through the ordinary DM / group message push. extra is always the event snapshot.
// exclude is the devices to exclude per recipient (an incoming call excludes online devices, see incomingExclusion); nil = all devices.
// It returns the targets accepted by the push-api (the whole batch for a group, one by one for DMs).
func (p *PushServer) postCallMessage(ctx *apicontext.ApiContext, d Delivery, targets []string, voipData string, ring bool, exclude map[string][]string) []string {
	extra, err := json.Marshal(d.Event.Data)
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", d.Event.CallID)).
			Errorf("[Push] marshal extra failed: %v", err)
		return nil
	}
	// sender goes into the Pubkey header: Moss uses it for the mute decision (whether the receiver muted the initiator), and in the DM scenario it is also
	// written as sender_pubkey into the chatId of the client payload (conversation location). A group invitation takes the inviter as the initiator;
	// when the snapshot has neither (a non-invitation payload of a group) the service identity is kept.
	sender := stringField(d.Event.Data, "inviterPubkey")
	if sender == "" {
		sender = stringField(d.Event.Data, "callerPubkey")
	}

	if isGroupEvent(d) {
		// A group is one payload, and the exclusion list is the union of all recipients: device IDs are unique per device and do not hit other people's devices (same as pushEnd).
		var all []string
		for _, t := range targets {
			all = mergeDeviceIDs(all, exclude[t])
		}
		voipTarget, operateDevices := voipTargetOf(all)
		if p.post(ctx, p.pushMessagePath(), pushMessageBody{
			MsgType: pushMsgTypeCall, ChatType: pushChatTypeGroup,
			ChatId:   stringField(d.Event.Data, "groupId"),
			Username: d.Event.PushUsername, GroupName: pushGroupName(d.Event),
			EventId: d.Event.CallID, ShouldRing: ring, Members: targets,
			VoipData: voipData, Extra: string(extra),
			PushVoipTarget: voipTarget, OperateDeviceIDS: operateDevices,
		}, d.Event.CallID, "group="+stringField(d.Event.Data, "groupId"), sender) {
			return targets
		}
		return nil
	}
	// The chatId of a DM is the **recipient** pubkey (Moss locates the receiver by it), and each target is sent individually.
	username := pushDMUsername(d.Event, voipData)
	var delivered []string
	for _, target := range targets {
		voipTarget, operateDevices := voipTargetOf(exclude[target])
		if p.post(ctx, p.pushMessagePath(), pushMessageBody{
			MsgType: pushMsgTypeCall, ChatType: pushChatTypeDM, ChatId: target,
			Username: username, EventId: d.Event.CallID, ShouldRing: ring,
			Members: []string{}, VoipData: voipData, Extra: string(extra),
			PushVoipTarget: voipTarget, OperateDeviceIDS: operateDevices,
		}, d.Event.CallID, "dm="+logmask.Pubkey(target), sender) {
			delivered = append(delivered, target)
		}
	}
	return delivered
}

// pushGroupName: the groupName of a group /pushMessage is the group name reported by the client, falling back to pushDisplayName if none
// (an empty value is silently dropped by Moss). /cancelCall has no such check and sends the reported value directly (may be empty).
func pushGroupName(e Event) string {
	if e.PushGroupName != "" {
		return e.PushGroupName
	}
	return pushDisplayName
}

// pushDMUsername is the username of a DM /pushMessage. For the missed-call notice (Push-003, no voipData), when the client did not report a name it falls
// back to pushDisplayName: with both username and content empty, the title and body generated by the push service are empty, the APNs payload has no
// aps.alert, and iOS neither starts the notification extension nor shows anything.
// The incoming-call VoIP (Push-001) keeps the reported value: for a non-contact the iOS client uses a non-empty username as the CallKit caller name,
// and a fallback placeholder would replace the generic incoming-call text.
func pushDMUsername(e Event, voipData string) string {
	if e.PushUsername == "" && voipData == "" {
		return pushDisplayName
	}
	return e.PushUsername
}

// pushEnd ends (Push-002): POST /cancelCall, stopping the incoming-call UI already brought up on offline devices.
//
// Two confirmed limitations on the Moss side: the voip_cancel worker only sends APNs VoIP tokens,
// so Android (FCM) does not receive the cancel (a gap in the Moss implementation); the 60s idempotency of /cancelCall by
// voipData.uuid has been removed in newer versions of the push service (it does no idempotent deduplication);
// older versions of the push service still swallow a second cancel of the same call within 60s.
//
// exclude is the bare device IDs to exclude per recipient (otherDevice + operateDeviceIDS); empty = allDevice.
// A DM is sent per person with each one's own list; a group is one payload using the union of all recipient lists: device IDs are unique per device,
// and the Moss side compares by the device the token belongs to, so the union does not hit other people's devices.
func (p *PushServer) pushEnd(ctx *apicontext.ApiContext, d Delivery, targets []string, exclude map[string][]string) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", d.Event.CallID))
	if strings.TrimSpace(p.config.Moss.PushCancelVoipPath) == "" {
		logger.Debugf("[Push] end skipped: PushCancelVoipPath not configured offline=%d", len(targets))
		return
	}
	isGroup := isGroupEvent(d)
	handle := stringField(d.Event.Data, "callerPubkey")
	if isGroup {
		handle = stringField(d.Event.Data, "groupId")
	}
	voip, err := json.Marshal(pushVoipData{
		UUID: d.Event.CallID, Handle: handle, Type: pushVoipTypeCancel,
	})
	if err != nil {
		logger.Errorf("[Push] marshal voipData failed: %v", err)
		return
	}
	extra, err := json.Marshal(d.Event.Data)
	if err != nil {
		logger.Errorf("[Push] marshal extra failed: %v", err)
		return
	}

	if isGroup {
		var all []string
		for _, t := range targets {
			all = mergeDeviceIDs(all, exclude[t])
		}
		target, operateDevices := voipTargetOf(all)
		p.post(ctx, p.config.Moss.PushCancelVoipPath, pushGroupMessage{
			MsgType: pushMsgTypeCall, ChatId: stringField(d.Event.Data, "groupId"),
			ChatType: pushChatTypeVoipCancel, UserName: d.Event.PushUsername, GroupName: d.Event.PushGroupName,
			Content: "", EventId: d.Event.CallID, Members: targets,
			ShouldRing: false, Extra: string(extra), VoipData: string(voip),
			PushVoipTarget: target, OperateDeviceIDS: operateDevices,
		}, d.Event.CallID, "group="+stringField(d.Event.Data, "groupId"), "")
		return
	}
	// The chatId of a DM is the recipient's own pubkey (existing format), and each target is sent individually.
	for _, t := range targets {
		target, operateDevices := voipTargetOf(exclude[t])
		p.post(ctx, p.config.Moss.PushCancelVoipPath, pushDMMessage{
			MsgType: pushMsgTypeCall, ChatId: t, ChatType: pushChatTypeVoipCancel,
			UserName: d.Event.PushUsername, Content: "", EventId: d.Event.CallID,
			ShouldRing: false, Extra: string(extra), VoipData: string(voip),
			PushVoipTarget: target, OperateDeviceIDS: operateDevices,
		}, d.Event.CallID, "dm="+logmask.Pubkey(t), "")
	}
}

// PushRingCancel cancels (Push-002) for people who are "still ringing": the recipients and excluded devices are given precisely by the sender (CmdRingCancel,
// addRingCancel). Every iOS VoIP push must be reported to CallKit, and pushing to a device that is not ringing brings the incoming-call UI up again,
// so nothing is widened here (offline people are not merged in, the caller is not added) and it only narrows: first keep the people who received the incoming-call VoIP of this call,
// then exclude the devices online on WS right now (they are wrapped up by the WS call.end of the same transaction, see planRingCancel).
func (p *PushServer) PushRingCancel(ctx *apicontext.ApiContext, d Delivery) {
	if len(d.Targets) == 0 {
		return
	}
	if !p.enabled() {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", d.Event.CallID)).
			Debugf("[Push] ring cancel skipped: push not configured targets=%d", len(d.Targets))
		return
	}
	targets := d.Targets
	if p.rung != nil {
		// Push only to people who "received the incoming-call VoIP of this call": a person whose incoming-call push was not accepted never received a VoIP and is wrapped up by the WS call.end
		// (devices that were online at the incoming call and rang over WS only are recorded per device, see planRingCancel)
		// (Apple: do not cancel the call by push after the initial push, communicate over the established connection). When no record can be found nothing is pushed: better to rely on client
		// signalling / reconciliation / the local deadline to wrap up than to bring up a device that never rang.
		rung, err := p.rung.Filter(d.Event.CallID, targets)
		if err != nil {
			log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", d.Event.CallID)).
				Warnf("[Push] ring cancel skipped: rung lookup failed: %s", log.SafeErr(err))
			return
		}
		targets = rung
	}
	if len(targets) == 0 {
		return
	}
	plan := p.planRingCancel(ctx, d, targets)
	log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", d.Event.CallID)).
		Infof("[Push] ring cancel plan ringing=%d rung=%d onlineExcludedDevices=%d skippedAllOnline=%d routeLookupFailed=%d pushed=%d",
			len(d.Targets), len(targets), plan.onlineExcluded, plan.skippedAllOnline, plan.lookupFailed, len(plan.targets))
	if len(plan.targets) == 0 {
		return
	}
	p.pushEnd(ctx, d, plan.targets, plan.exclude)
}

// ringCancelPlan is the recipients of one cancel and the excluded devices per person.
type ringCancelPlan struct {
	targets          []string
	exclude          map[string][]string // recipient -> excluded bare device IDs
	onlineExcluded   int                 // number of devices excluded because they are online (WS already sent call.end)
	skippedAllOnline int                 // number of people skipped as a whole because all their VoIP devices are online
	lookupFailed     int                 // number of people pushed as usual by the original behaviour because the route could not be queried
}

// planRingCancel excludes devices that are "online on WS right now" from the cancel (as observed):
// a device that was offline at the incoming call connects to WS after being woken by VoIP, and at the end the same call.end has already arrived over WS and the client has ended
// CallKit with it; the cancel VoIP that arrives later must again be reported to CallKit as iOS requires, so the incoming-call UI flashes once more. Apple
// (Responding to VoIP Notifications from PushKit): do not cancel the call by push after the initial push, communicate over the already established
// network connection. Therefore online devices go only through the WS call.end, and the cancel is pushed only to devices that are still offline.
//
// Device granularity: the route field `<uuid>_<connection time>` is cut to the bare uuid, merged with the accepting / declining device and handed to the push service through otherDevice +
// operateDeviceIDS, which excludes by the device the VoIP token belongs to (push_tokens.device_id, the same
// Device-ID header). When all VoIP devices of a recipient are online the person is skipped as a whole (/queryDevices is queried; if not configured / failed it is sent as usual,
// and the Moss side sends nothing when no token is left after the exclusion, with the same result and just one more request).
//
// Route query failed: keep the original behaviour (exclude only the accepting / declining device) and push as usual, logging a Warn: better to flash once more than to let an offline device keep ringing.
func (p *PushServer) planRingCancel(ctx *apicontext.ApiContext, d Delivery, targets []string) ringCancelPlan {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", d.Event.CallID))
	var base []string
	if d.ExcludeDeviceID != "" {
		base = []string{normalizeDeviceID(d.ExcludeDeviceID)}
	}
	// Devices that were online at the incoming call and received it over WS only: they never received the incoming-call VoIP, so the cancel is not pushed to them either, even if they are offline now.
	if p.rung != nil {
		ws, err := p.rung.WSOnly(d.Event.CallID)
		if err != nil {
			logger.Warnf("[Push] ring cancel ws-only lookup failed, may reach devices that only rang via WS: %s", log.SafeErr(err))
		}
		base = mergeDeviceIDs(base, ws)
	}
	plan := ringCancelPlan{exclude: make(map[string][]string, len(targets))}
	if p.routes == nil {
		plan.targets = targets
		for _, t := range targets {
			plan.exclude[t] = base
		}
		return plan
	}

	onlineBy := make(map[string][]string, len(targets))
	failed := make(map[string]bool)
	for _, t := range targets {
		routes, err := p.routes.DeviceRoutes(t)
		if err != nil {
			logger.Warnf("[Push] ring cancel route lookup failed, push without online exclusion pubkey=%s: %s", logmask.Pubkey(t), log.SafeErr(err))
			plan.lookupFailed++
			failed[t] = true
			continue
		}
		if online := onlineDeviceIDs(routes); len(online) > 0 {
			onlineBy[t] = online
		}
	}
	// moss.PushIOSAlwaysVoip: an online iOS device received the VoIP at the incoming call (a suspended app cannot receive the WS call.end), so the cancel is sent as usual, paired with the incoming call.
	// moss.PushIOSCancelSkipAwake: among them, those that fetched the active snapshot while ringing (awake) are not sent to and are wrapped up by the WS call.end (push_ios_voip.go).
	var ios map[string]map[string]bool
	if p.iosAlwaysVoip() && len(onlineBy) > 0 {
		var unknown int
		ios, unknown = p.iosAmong(ctx, logger, onlineBy)
		awake := p.dropAwake(logger, d.Event.CallID, ios)
		logger.Infof("[Push] ring cancel iosAlwaysVoip=%d osUnknown=%d awakeSkipped=%d", countDevices(ios), unknown, awake)
	}

	var withOnline []string
	for _, t := range targets {
		if failed[t] {
			plan.exclude[t] = base
			continue
		}
		online := withoutDevices(onlineBy[t], ios[t])
		merged := mergeDeviceIDs(base, online)
		plan.onlineExcluded += len(merged) - len(base)
		plan.exclude[t] = merged
		if len(online) > 0 {
			withOnline = append(withOnline, t)
		}
	}

	allOnline := p.allVoipDevicesExcluded(ctx, logger, withOnline, plan.exclude)
	for _, t := range targets {
		if allOnline[t] {
			plan.skippedAllOnline++
			continue
		}
		plan.targets = append(plan.targets, t)
	}
	return plan
}

// allVoipDevicesExcluded returns the recipients whose "registered VoIP devices are all in the exclusion list" (the cancel certainly has no token to send for them).
// When it cannot be queried (not configured / failed) it returns empty: the caller sends as usual and leaves the Moss side to filter by the exclusion list.
func (p *PushServer) allVoipDevicesExcluded(ctx *apicontext.ApiContext, logger *log.ContextLogger, pubkeys []string, exclude map[string][]string) map[string]bool {
	out := map[string]bool{}
	if len(pubkeys) == 0 || p.devices == nil || !p.devices.queryDevicesEnabled() {
		return out
	}
	devs, err := p.devices.QueryDevices(ctx, pubkeys)
	if err != nil {
		logger.Warnf("[Push] ring cancel queryDevices failed, push with online exclusion only: %s", log.SafeErr(err))
		return out
	}
	for _, pk := range pubkeys {
		list, ok := devs[pk]
		if !ok {
			list, ok = devs[strings.ToLower(pk)] // the push service uses the lower-case pubkey as the key
		}
		if !ok {
			continue // no result for this person: no conclusion is drawn
		}
		excluded := map[string]bool{}
		for _, id := range exclude[pk] {
			excluded[strings.ToLower(id)] = true
		}
		all := true
		for _, dv := range list {
			if !hasTokenType(dv.TokenTypes, "voip") {
				continue // the cancel sends only VoIP tokens (voipcancel of the push service)
			}
			id := strings.ToLower(strings.TrimSpace(dv.DeviceID))
			if id == "" || !excluded[id] { // a token without a deviceID cannot be excluded and must be sent as usual
				all = false
				break
			}
		}
		out[pk] = all
	}
	return out
}

// onlineDeviceIDs restores the Switchboard connection fields (`<uuid>_<connection time>`) to de-duplicated bare device IDs (lower case, sorted so that logs / tests are stable).
func onlineDeviceIDs(routes map[string]string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(routes))
	for field := range routes {
		id := deviceUUID(field)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// voipTargetOf expresses the excluded devices as pushVoipTarget + operateDeviceIDS of the push service (the same basis for /pushMessage and
// /cancelCall): nothing to exclude = allDevice, otherwise otherDevice.
func voipTargetOf(ids []string) (string, []string) {
	if len(ids) == 0 {
		return pushTargetAllDevice, []string{}
	}
	return pushTargetOtherDevice, ids
}

// mergeDeviceIDs appends the device IDs of add that are not yet present (case-insensitive, consistent with the push service comparison), keeping base first.
func mergeDeviceIDs(base, add []string) []string {
	seen := make(map[string]bool, len(base)+len(add))
	out := make([]string, 0, len(base)+len(add))
	for _, list := range [][]string{base, add} {
		for _, id := range list {
			k := strings.ToLower(id)
			if id == "" || seen[k] {
				continue
			}
			seen[k] = true
			out = append(out, id)
		}
	}
	return out
}

func hasTokenType(types []string, want string) bool {
	for _, t := range types {
		if t == want {
			return true
		}
	}
	return false
}

// PushMissed is the missed-call notice (Push-003): the same /pushMessage payload as the incoming call Push-001 (postCallMessage),
// just without voipData and with shouldRing=false: Moss then takes the ordinary push (not VoIP, no ringing), and extra is the snapshot of the same terminal state
// (or the current state when a group invitation expires), from which the client renders "missed call".
//
// It does not look at whether the recipient is online: it is a reminder left in the notification bar, not signalling (the legacy service also sent it unconditionally).
func (p *PushServer) PushMissed(ctx *apicontext.ApiContext, d Delivery) {
	if !p.enabled() || strings.TrimSpace(p.pushMessagePath()) == "" {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", d.Event.CallID)).
			Debugf("[Push] missed notice skipped: push not configured targets=%d", len(d.Targets))
		return
	}
	p.postCallMessage(ctx, d, d.Targets, "", false, nil)
}

// normalizeDeviceID removes the connection time suffix: the Switchboard connection field is <uuid>_<time>,
// while the operateDeviceIDS of the push side needs the bare device ID (the existing behaviour likewise cuts at the first _).
func normalizeDeviceID(deviceID string) string {
	if idx := strings.Index(deviceID, "_"); idx != -1 {
		return deviceID[:idx]
	}
	return deviceID
}

func stringField(data map[string]any, key string) string {
	if data == nil {
		return ""
	}
	if v, ok := data[key].(string); ok {
		return v
	}
	return ""
}

// post sends one Moss push request and returns whether the push-api accepted it (HTTP 200 and a successful business code). When senderPubkey is non-empty it overrides the Pubkey header: /pushMessage uses that header
// as the message initiator (mute decision + DM conversation location), so the business caller / inviter must be filled in, not the service identity;
// /cancelCall does not read it, so an empty value keeps the service identity. The push-api does not verify signatures, and the header is a pure declaration.
// It connects directly to the push-api (PushServiceBaseUrl) and not through the gateway: the gateway verifies signatures on these two paths, and with a changed Pubkey header the signature can never match
// (the gateway verifies signatures on every request, so pushes sent through it would all get 401).
//
// target names the recipient in the log lines: the shortened pubkey of a DM recipient or the group id.
func (p *PushServer) post(ctx *apicontext.ApiContext, path string, body any, callID, target, senderPubkey string) bool {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", callID))
	payload, err := json.Marshal(body)
	if err != nil {
		logger.Errorf("[Push] marshal body failed path=%s target=%s: %v", path, target, err)
		return false
	}
	var signData map[string]any
	if err := json.Unmarshal(payload, &signData); err != nil {
		logger.Errorf("[Push] rebuild sign data failed path=%s target=%s: %v", path, target, err)
		return false
	}
	headers, err := request.MossApiReqHeaderParse(p.config, http.MethodPost, path, "", signData)
	if err != nil {
		// A bad service key or request token: an operator problem, every push fails the same way.
		logger.Errorf("[Push] sign failed path=%s target=%s: %s", path, target, log.SafeErr(err))
		return false
	}
	if senderPubkey != "" {
		headers["Pubkey"] = senderPubkey
	}

	url := strings.TrimRight(p.config.Moss.PushServiceBaseUrl, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		logger.Errorf("[Push] build request failed path=%s target=%s: %s", path, target, log.SafeErr(err))
		return false
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.http.Do(req)
	if err != nil {
		logger.Warnf("[Push] request failed path=%s target=%s: %s", path, target, log.SafeErr(err))
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		logger.Warnf("[Push] non-200 path=%s target=%s status=%d bodyBytes=%d", path, target, resp.StatusCode, len(raw))
		return false
	}
	// The existing code looks only at the HTTP status and not the body; the code decision is added here, otherwise a business failure of the push-api would be taken as success.
	var env mossEnvelope[json.RawMessage]
	if err := json.Unmarshal(raw, &env); err != nil {
		logger.Debugf("[Push] response not an envelope path=%s target=%s bodyBytes=%d", path, target, len(raw))
		return true
	}
	if env.Code != mossCodeOK {
		// The message comes from the push service: bounded and scrubbed before it is logged.
		logger.Warnf("[Push] rejected path=%s target=%s code=%d msg=%q", path, target, env.Code, log.Clip(env.Msg, 200))
		return false
	}
	return true
}
