package service

import (
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// The downlink event contract is described in docs/push-events.md.
//
// The data of the three **signalling** events is one and the same structure CallSnapshot (snapshotOf), field by field identical to the snapshot entry of GET /calls/active
// and to the business payload of Push. The client therefore maintains only one set of parsing and state-applying logic:
// whether the state comes from a snapshot, WS or Push, the same function is used.
//
// 1v1 and group no longer have separate cmd sets: the client action is decided only by the conversation type, and chatType is in the payload,
// so splitting into two cmds would make the same decision twice (dispatch by cmd first, then by chatType inside the function).
//
// call.toast is the only exception: it carries no state, see evToast for the reason.
const (
	CmdIncoming    = "call.incoming"     // EV-001 incoming call and group invitation
	CmdEnd         = "call.end"          // EV-002 end (stop ringing / hang up / group call ended)
	CmdGroupBanner = "call.group.banner" // EV-005 group call banner
	CmdToast       = "call.toast"        // EV-007 text-only notice
	// CmdMissed is not a WS event: it goes only through the Push-003 missed-call notice (/pushMessage regular push), and the delivery layer
	// does not send it to Switchboard. Online people have already received the call.end of the same terminal state over WS.
	CmdMissed = "call.missed"
	// CmdRingCancel is not a WS event either: it goes only through the Push-002 cancel (/cancelCall, VoIP CALL_CANCEL), and the recipients are
	// **given precisely by the sender as "still ringing right now"**, regardless of whether they are online. Every iOS VoIP push must
	// be reported to CallKit, and pushing it to a device that has already declined / answered / hung up would bring the incoming-call UI up again, so the cancel is pushed only to people who are ringing;
	// being online makes no difference: a background app woken by the incoming-call VoIP still needs the cancel push to dismiss the system call UI even if it is connected over WS.
	CmdRingCancel = "call.ring_cancel"
)

// The toast keys follow the product text catalogue.
// The server sends only the key and the parameters, and the text and its translations stay on the client: changing a text does not require a server release,
// and the same sentence does not have to be maintained on both sides.
const (
	ToastCalleeVoiceRequest = "call_callee_voice_request_message" // XX requests a voice call
	ToastCalleeVideoRequest = "call_callee_video_request_message" // XX requests a video call
	// ToastGroupInviteBusy: XX started a group voice / video call, and you are in a call and cannot join for now.
	// Voice vs video is given by params.isVideo (the product text catalogue has only one key for the group scenario).
	ToastGroupInviteBusy = "call_group_call_invite_busy_tip"
)

// A group call that nobody joined timed out: the end notice in the matching language is sent to the initiator only.
const endReasonTimeoutRetryKey = "call_timeout_retry_tip"

// dataCalleeNotAlerted is the structured mark added to the data of the **caller's** call.end when a 1v1 call times out while ringing ([API-008]).
// No text is sent and no text key is used: on seeing the mark the client shows its existing "no answer" text.
// It is added only when every device of the callee reported "not alerted", the reports carried callerFriend=true (friends), and the hint quota
// of this caller -> callee pair was taken; its value is always true. The callee's copy and every other case never carry it (false is never written).
// The mark does not name do-not-disturb / Focus and does not reveal the other party's device state.
const dataCalleeNotAlerted = "calleeNotAlerted"

// The code of EV-007: the client decides from the code which data replaces the @@ placeholders in toastText.
// toastCodePlain is a fixed code that stands for plain text without placeholders; every other code corresponds to one
// text. The values are assigned by this service, and retired values are not reused.
const toastCodePlain = 1

var toastCodes = map[string]int{
	ToastGroupInviteBusy:    2, // @@ = initiator (params.inviterPubkey)
	ToastCalleeVoiceRequest: 3, // @@ = caller (params.callerPubkey)
	ToastCalleeVideoRequest: 4, // same as above
}

// toastFallbackTexts is the built-in fallback of toastText (the texts of the product text catalogue, with XX written as @@):
// used when i18n is not configured / the snapshot could not be pulled / the entry is not registered, which guarantees that toastText always has a value (iOS parses it as required,
// and a missing field makes the whole notice be dropped). A new toast key must also get an entry here (a test guards this).
var toastFallbackTexts = map[string]string{
	ToastGroupInviteBusy:    "@@ started a group voice/video call, but you are in a call and cannot join for now",
	ToastCalleeVoiceRequest: "@@ requests a voice call",
	ToastCalleeVideoRequest: "@@ requests a video call",
}

// Event is the downlink envelope. Now that the payload is uniformly the complete snapshot, every event is self-contained:
// the former selfContained flag, which marked whether the payload was enough for local convergence, was always true and has been deleted;
// the version fence is therefore simplified to "apply if greater than the local version, whether contiguous or not".
type Event struct {
	// CallID is not put into JSON: it is an internal copy of Data["callId"], used by the delivery layer for the collapse key
	// and logs. Repeating it in the envelope would only create a trap of "which one to trust when the two differ".
	CallID string `json:"-"`
	// StateVersion is likewise not put into JSON and is used only for delivery-layer logs and deduplication; the client reads Data["stateVersion"].
	StateVersion int64 `json:"-"`

	Cmd        string         `json:"cmd"`
	OccurredAt int64          `json:"occurredAt"`
	Data       map[string]any `json:"data"`

	// PushUsername / PushGroupName are used only for the username / groupName of push payloads,
	// and do not go into the WS envelope or the snapshot. They come from the display names of the call; for a group invitation call the name reported by the inviter is used.
	PushUsername  string `json:"-"`
	PushGroupName string `json:"-"`

	// EndReasonKey is used only by the delivery layer to generate data.endReason in the recipient's language; the key is not sent down.
	EndReasonKey string `json:"-"`
}

// Delivery is one delivery filtered by recipient; ExcludeDeviceID serves the "the person's other devices" semantics.
// Ctx carries the trace of the request that triggered the event: delivery runs asynchronously after the transaction commits, and without it the trace chain would break.
type Delivery struct {
	Targets         []string
	ExcludeDeviceID string
	Event           Event
	Ctx             *apicontext.ApiContext
	// EnqueuedAt is filled in by the sink when it enqueues, and delivery logs use it to compute the queueing delay (queueMs).
	EnqueuedAt time.Time
}

// EventSink is the downlink adapter port: online goes through Switchboard (a new category), offline goes through
// Moss VoIP / FCM; the channel selection and the collapse / TTL rules belong to the sink implementation.
type EventSink interface {
	Deliver(ctx *apicontext.ApiContext, d Delivery)
}

// pending collects events inside the transaction and delivers them together after a successful commit (notifications are not queued, best effort).
// pending collects actions that are decided inside the transaction but executed after the commit: downlink events (items) and later in-process actions (after,
// such as the expiry timer of the leave confirmation). On a rollback the whole pending is discarded, so no action is left without a corresponding fact.
type pending struct {
	items []Delivery
	after []func()
}

// afterCommit registers an action to run after the commit (executed with flush).
func (p *pending) afterCommit(fn func()) { p.after = append(p.after, fn) }

func (p *pending) add(targets []string, excludeDev string, ev Event) {
	if len(targets) == 0 {
		return
	}
	p.items = append(p.items, Delivery{Targets: targets, ExcludeDeviceID: excludeDev, Event: ev})
}

func (s *Service) flush(ctx *apicontext.ApiContext, p *pending) {
	for _, d := range p.items {
		s.events.Deliver(ctx, d)
	}
	for _, fn := range p.after {
		fn()
	}
}

// ev builds an event with an **explicit** state / ver and does not read them from c.
//
// The new version returned by a conditional update and the target state of the transition are often not yet written back to the domain object, so having the constructor read them from c
// would require every call site to remember to write them back first: forgetting once emits an event with a stale version, which the client silently
// drops through the version fence, leaving no clue at all when investigating. Passing them explicitly makes this visible at compile time.
func ev(cmd string, c *call.Call, state call.State, ver, atMS int64, v snapView) Event {
	cp := *c
	cp.State, cp.StateVersion = state, ver
	username := c.CallerName
	if v.inviterName != "" {
		username = v.inviterName
	}
	return Event{
		CallID:        c.CallID,
		StateVersion:  ver,
		Cmd:           cmd,
		OccurredAt:    atMS,
		Data:          snapshotOf(&cp, v),
		PushUsername:  username,
		PushGroupName: c.GroupName,
	}
}

// evIncoming: shared by 1v1 incoming calls and group call invitations. In the group scenario v carries the person's own invitation information
// (the payload is built per recipient, with the same rules as the active snapshot).
func evIncoming(c *call.Call, state call.State, ver, atMS int64, v snapView) Event {
	return ev(CmdIncoming, c, state, ver, atMS, v)
}

// evEnd: ends the UI related to this call on this device.
//
// ⚠️ It does not equal "the call has ended": state = ANSWERED means another device answered and the call is still going on,
// so the client should stop ringing but **must not record a missed call**; for a group, ACTIVE means the call is still going and the person is merely no longer
// an invitee. The difference is told only by state.
//
// The persisted end reason and endedAt are not sent down; for the event sent to the initiator when a group call times out with nobody joining,
// the delivery layer adds the endReason text through EndReasonKey; when the callee of a 1v1 call was not alerted of the incoming call, the caller's copy
// also carries data.calleeNotAlerted (see addDMEndCallerMark). The call entry in the chat page is still rendered from the Nostr record.
func evEnd(c *call.Call, state call.State, ver, atMS int64, v snapView) Event {
	return ev(CmdEnd, c, state, ver, atMS, v)
}

// evToast: a text-only event (EV-007).
//
// It is the only exception where data is **not** a CallSnapshot, and that is deliberate: the recipient is not a participant of this call
// at this moment, and sending a snapshot would feed a call that has nothing to do with them into the client state machine. It therefore **carries no
// stateVersion** and does not take part in the version fence.
//
// callId is included: the client uses it to match the toast with the call record that arrives later, and to deduplicate repeated arrivals.
// A missed delivery needs no compensation: the trace is kept by the call record (the "busy message"), and the toast only serves immediacy.
//
// toastText (**a text template already localized to the recipient's language**, always present) is added by the delivery layer once it knows who the recipient is,
// see toastDataFor in switchboard_helper.go: the recipient is not yet determined when the event is built here, so it cannot be filled in.
func evToast(callID, key string, atMS int64, params map[string]any) Event {
	code, ok := toastCodes[key]
	if !ok {
		code = toastCodePlain
	}
	if params == nil {
		params = map[string]any{} // the field is always present; a text without placeholders also gets an empty object
	}
	data := map[string]any{"callId": callID, "toastKey": key, "code": code, "params": params}
	return Event{CallID: callID, Cmd: CmdToast, OccurredAt: atMS, Data: data}
}

func evGroupBanner(c *call.Call, state call.State, ver, atMS int64, v snapView) Event {
	return ev(CmdGroupBanner, c, state, ver, atMS, v)
}

// evMissed: missed-call notice (Push-003); the payload is a snapshot like for the other events (the same terminal state, or the
// current state when a group invitation expires); the delivery layer sends it in the same format as an incoming call, just without voipData, see PushMissed in push_server.go.
// While a group call is still going on, v must carry the member list (consistent with the WS event of the same version); for a terminal state the zero value is enough.
func evMissed(c *call.Call, state call.State, ver, atMS int64, v snapView) Event {
	return ev(CmdMissed, c, state, ver, atMS, v)
}

// addRingCancel sends the cancel push (CmdRingCancel) to people who are still ringing. A non-empty excludeDev = the person's other devices
// (the call was answered / declined on that device and the local call has ended, and pushing again would make iOS bring the incoming-call UI up again). v is as in evMissed.
func addRingCancel(p *pending, ringing []string, excludeDev string, c *call.Call, state call.State, ver, atMS int64, v snapView) {
	p.add(ringing, excludeDev, ev(CmdRingCancel, c, state, ver, atMS, v))
}

// addDMEnd: the 1v1 terminal event goes to all devices of both parties; when the callee **rang but did not answer** (RINGING before the transition, and not
// rejected by the callee themselves), a missed-call notice is added for them, on the same basis as the legacy service
// "caller cancelled / ring timeout -> missed-call notice"; the caller dropping while ringing, the room becoming invalid and similar endings count as well.
//
// When called, c.State must still be the state before the transition (terminate does not change it).
//
// The cancel push (CmdRingCancel) is sent only when the state before the transition was RINGING, because then the callee devices are ringing:
// caller cancel / timeout / drop and so on -> all callee devices; the callee declined (REJECTED) on one device -> the callee's other devices
// (actorDv = the device that declined, whose local call has ended). A hang-up after connection sends none: nobody is ringing.
func addDMEnd(p *pending, c *call.Call, to call.State, ver, atMS int64, actorDv string) {
	addDMEndCallerMark(p, c, to, ver, atMS, actorDv, false)
}

// addDMEndCallerMark is addDMEnd, except that when calleeNotAlerted is true the data of the caller's call.end also carries
// calleeNotAlerted: true (dataCalleeNotAlerted) and the callee's copy does not, so the two are split into two deliveries.
// When it is false the field is absent (false is never written) and both share one delivery (the original behaviour).
func addDMEndCallerMark(p *pending, c *call.Call, to call.State, ver, atMS int64, actorDv string, calleeNotAlerted bool) {
	if !calleeNotAlerted {
		p.add([]string{c.CallerPubkey, c.CalleePubkey}, "", evEnd(c, to, ver, atMS, snapView{}))
	} else {
		callerEnd := evEnd(c, to, ver, atMS, snapView{}) // Data is a new map built by snapshotOf; changing it does not affect the callee's copy
		callerEnd.Data[dataCalleeNotAlerted] = true
		p.add([]string{c.CallerPubkey}, "", callerEnd)
		p.add([]string{c.CalleePubkey}, "", evEnd(c, to, ver, atMS, snapView{}))
	}
	if c.State != call.StateRinging {
		return
	}
	if to == call.StateRejected {
		// When the declining device is unknown nothing is pushed: better to miss one (the other devices wrap up with the local client deadline) than to bring the declining device up again
		if actorDv != "" {
			addRingCancel(p, []string{c.CalleePubkey}, actorDv, c, to, ver, atMS, snapView{})
		}
		return
	}
	p.add([]string{c.CalleePubkey}, "", evMissed(c, to, ver, atMS, snapView{}))
	addRingCancel(p, []string{c.CalleePubkey}, "", c, to, ver, atMS, snapView{})
}

// addGroupMissed: when a group call ends, each invitee who is still ringing (invitation not expired, not accepted) gets a missed-call notice.
// Only calls after activation are considered: invitation rows pre-written during CREATING have not rung yet; by definition the grace period has no valid invitation.
// When called, c.State must still be the state before the transition.
func (s *Service) addGroupMissed(ctx *apicontext.ApiContext, tx *ent_call.Tx, p *pending,
	c *call.Call, to call.State, ver int64, now time.Time) {
	if c.State != call.StateActive && c.State != call.StateEmptyGrace {
		return
	}
	invs, err := s.InviteRepo.ListValid(ctx, tx, c.CallID, now)
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", c.CallID)).
			Warnf("[Call] ringing invitees lookup failed, missed notice skipped: %s", log.SafeErr(err))
		return
	}
	var ringing []string
	for _, inv := range invs {
		if inv.AcceptedAt == 0 {
			ringing = append(ringing, inv.InviteePubkey)
		}
	}
	p.add(ringing, "", evMissed(c, to, ver, now.UnixMilli(), snapView{}))
	// The same batch of "invitees still ringing" receive the cancel push; members who accepted / declined / were not invited get none
	addRingCancel(p, ringing, "", c, to, ver, now.UnixMilli(), snapView{})
}
