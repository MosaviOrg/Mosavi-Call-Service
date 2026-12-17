// Package call defines the domain types of the call service: state machine, terminal reasons and runtime parameters.
// See docs/architecture.md and docs/response-codes.md for the design;
// the domain layer imports no provider SDK / HTTP client.
package call

import "time"

type CallType string

const (
	CallTypeOneToOne CallType = "ONE_TO_ONE"
	CallTypeGroup    CallType = "GROUP"
)

// ChatType is the conversation type value of the client contract (components/ChatType in the API definition): 1 = 1v1, 2 = group chat.
// The database and the domain layer use readable enums (CHECK constraint on call_type), and the mapping happens once at the outbound boundary;
// the chatType of the request body uses the same values, so both client sides share one type.
func (t CallType) ChatType() int {
	if t == CallTypeGroup {
		return 2
	}
	return 1
}

type State string

const (
	StateCreating      State = "CREATING"
	StateCallerJoining State = "CALLER_JOINING"
	StateRinging       State = "RINGING"
	StateAnswered      State = "ANSWERED"
	StateConnected     State = "CONNECTED"
	StateActive        State = "ACTIVE"
	StateEmptyGrace    State = "EMPTY_GRACE"
	StateRejected      State = "REJECTED"
	StateCanceled      State = "CANCELED"
	StateMissed        State = "MISSED"
	StateFailed        State = "FAILED"
	StateEnded         State = "ENDED"
)

func (s State) Terminal() bool {
	switch s {
	case StateRejected, StateCanceled, StateMissed, StateFailed, StateEnded:
		return true
	}
	return false
}

// ReachedPublishWindow decides whether a call entered the Nostr record publish window:
// the caller (the first member for a group) has been confirmed in the room, i.e. a 1v1 call reached RINGING / a group call reached ACTIVE.
// On a terminal transition it is judged by the state before the transition (the publish window of the response-code and push definitions).
func ReachedPublishWindow(from State) bool {
	switch from {
	case StateRinging, StateAnswered, StateConnected, StateActive, StateEmptyGrace:
		return true
	}
	return false
}

type EndReason string

const (
	ReasonReject           EndReason = "reject"
	ReasonCancel           EndReason = "cancel"
	ReasonTimeout          EndReason = "timeout"
	ReasonHangup           EndReason = "hangup"
	ReasonNetwork          EndReason = "network"
	ReasonCreateFailed     EndReason = "create_failed"
	ReasonFirstJoinTimeout EndReason = "first_join_timeout"
	ReasonCallerLeft       EndReason = "caller_left"
	ReasonJoinTimeout      EndReason = "join_timeout"
	ReasonRoomUnavailable  EndReason = "room_unavailable"
	ReasonMeetingEnded     EndReason = "meeting_ended"
	ReasonRoomExpired      EndReason = "room_expired"
	ReasonCalleeUnreach    EndReason = "callee_unreachable"
	ReasonEmptyTimeout     EndReason = "empty_timeout"
	// ReasonProviderUnavailable: the provider queries needed by the final judgement on expiry (snapshot / room lookup) kept failing
	// for longer than Timers.SnapshotGiveUp after the original deadline, so waiting is abandoned and a fallback terminal state is set. Without it, during a provider outage
	// such calls would stay in a non-terminal state forever (neither advancing nor ending), occupying the active slots and stopping both sides from calling.
	ReasonProviderUnavailable EndReason = "provider_unavailable"
	// ReasonBusy: the other party is already in a call and the call is rejected on the spot. Such a call never creates a room and
	// never rings, but a call record **must still be kept**: otherwise an incoming call would be swallowed silently and leave no trace afterwards.
	ReasonBusy EndReason = "busy"
)

// TransitionSource maps to call_state_transitions.transition_source.
type TransitionSource string

const (
	SourceAPI      TransitionSource = "api"
	SourceWebhook  TransitionSource = "webhook"
	SourceDeadline TransitionSource = "deadline"
	SourcePresence TransitionSource = "presence"
)

type SessionState string

const (
	SessionJoined     SessionState = "JOINED"
	SessionLeft       SessionState = "LEFT"
	SessionSuperseded SessionState = "SUPERSEDED"
)

// Call is the domain view of a row of the calls table.
// Business timestamps are always UTC milliseconds.
type Call struct {
	CallID           string
	CallType         CallType
	ConversationID   string
	GroupID          string // group calls only
	State            State
	StateVersion     int64
	CallerPubkey     string
	CalleePubkey     string // 1v1 only
	CallerDeviceID   string
	AcceptedDeviceID string
	// CallerName / GroupName are display names reported by the caller at creation, used only as the username /
	// groupName of push payloads, shown when the client finds no local remark. Not part of the snapshot.
	CallerName string
	GroupName  string
	// PendingToasts: members blocked by the busy rule, to whom the "did not join" notice is pushed only after the group call record "created" is sent -> inviter.
	// Written with the Insert when the call is created, then read and modified through CallRepo.AddPendingToasts / TakePendingToasts.
	PendingToasts map[string]string
	IsVideo       bool
	RoomURL       string
	RoomExpAt     int64

	CreatingDeadlineAt int64
	// CreationLeaseUntil is the creation continuation lease (ms). A valid lease means the first POST /calls is still creating the
	// room at the provider, and a resend from the same caller + callee + device returns CALL_CREATING; after expiry a conditional update
	// ensures only one resend takes over and continues, so no call stays stuck in CREATING with nobody advancing it.
	CreationLeaseUntil     int64
	FirstJoinDeadlineAt    int64
	RingDeadlineAt         int64
	JoinDeadlineAt         int64
	LeaveConfirmDeadlineAt int64
	GraceDeadlineAt        int64

	ConnectedAt    int64
	EndedAt        int64
	EndReason      EndReason
	StateChangedAt int64
}

// RecordKind is the publish timing of a call record (call_nostr_publish_tasks.kind).
// A 1v1 call has only ended; a group call also has created, sent on first activation so the entry appears in the group conversation immediately (existing behaviour).
type RecordKind string

const (
	RecordCreated RecordKind = "created"
	RecordEnded   RecordKind = "ended"
)

// Session is the domain view of one media connection (the call_sessions table).
type Session struct {
	CallID    string
	UserID    string
	SessionID string
	State     SessionState
	JoinedAt  int64
	LeftAt    int64
}

// Invite is a group invitation (the call_invites table); valid = not expired and the member is not in the room.
// AcceptedAt != 0 means accepted but not yet in the room (joining in members[]); DeadlineAt is then the
// deadline to join the room after accepting, not the ringing deadline.
type Invite struct {
	CallID        string
	InviteePubkey string
	InviterPubkey string
	InviterName   string // display name reported by the inviter with /invite, used by the incoming-call push to this invitee
	DeadlineAt    int64
	AcceptedAt    int64
	// InvitedAt is the time (ms) of this invitation round = created_at of the invitation row, refreshed on re-invitation. Sent as invitedAt,
	// from which the client tells invitation rounds apart: the inviteDeadlineAt of a re-invitation made while "nobody has joined" is capped at the overall deadline,
	// the same as in the first round, so it cannot identify the round.
	InvitedAt int64
}

func (i Invite) ValidAt(now time.Time) bool {
	return i.DeadlineAt > now.UnixMilli()
}

// Timers gathers all runtime parameters (see docs/architecture.md).
// Values can be overridden by configuration; a zero value takes the default.
type Timers struct {
	Creating     time.Duration // creation convergence
	FirstJoin    time.Duration // first join of the room
	Ring         time.Duration // ringing / group invitation
	Join         time.Duration // joining the room after accepting
	LeaveConfirm time.Duration // session replacement confirmation (1v1 only)
	Grace        time.Duration // grace period for an empty group room
	TokenTTL     time.Duration // credential validity
	// ClientSlack is the margin of the join deadline sent to clients over the deadline the server judges by.
	// ringDeadlineAt (create response and incoming-call event / push / snapshot) adds another 15s (service.ringDeadlineSlack).
	// The server decides timeouts at FirstJoin / Join, and the join deadline given to the client is this much later:
	// the client uses it only to decide "when to stop waiting", and the margin guarantees it never gives up before the server,
	// which would declare dead a call the server is still advancing (CreateCallData.joinDeadlineAt in the API definition).
	ClientSlack  time.Duration
	RoomTTLDM    time.Duration // exp of a 1v1 room
	RoomTTLGroup time.Duration // exp of a group room
	ScanEvery    time.Duration // deadline scan period
	Reconcile    time.Duration // presence reconciliation period
	// PresenceGrace is the minimum session age at which the **absence** from a presence snapshot is trusted.
	// The presence REST of a provider may be an eventually consistent view (delays of the order of 15s): a user who has just joined
	// not showing up in the snapshot is normal rather than a leave. A webhook joined is a definite fact and must override the snapshot's
	// absence; only when the join is older than this duration and the snapshot still does not show the user can the absence serve as evidence of leaving.
	// Without this threshold, reconciliation would judge a call that has just connected as "everyone left" from a snapshot
	// that has not yet synchronized anyone, and end it by mistake.
	PresenceGrace time.Duration
	// SnapshotGiveUp is how long, counted from the **original deadline**, to keep waiting at most when the provider queries of the final judgement on expiry keep failing.
	// During that time the deadline keeps its original value and every scan round retries (once a query succeeds on any instance the normal final judgement applies); beyond it
	// the call falls back to the terminal state provider_unavailable.
	SnapshotGiveUp time.Duration
}

func DefaultTimers() Timers {
	return Timers{
		Creating:       20 * time.Second,
		FirstJoin:      20 * time.Second,
		Ring:           45 * time.Second,
		Join:           20 * time.Second,
		LeaveConfirm:   5 * time.Second,
		Grace:          60 * time.Second,
		TokenTTL:       60 * time.Second,
		ClientSlack:    5 * time.Second,
		RoomTTLDM:      2 * time.Hour,
		RoomTTLGroup:   4 * time.Hour,
		ScanEvery:      5 * time.Second,
		Reconcile:      30 * time.Second,
		PresenceGrace:  90 * time.Second, // several times the documented 15s delay
		SnapshotGiveUp: 60 * time.Second,
	}
}

func (t Timers) OrDefaults() Timers {
	d := DefaultTimers()
	pick := func(v, def time.Duration) time.Duration {
		if v <= 0 {
			return def
		}
		return v
	}
	return Timers{
		Creating:       pick(t.Creating, d.Creating),
		FirstJoin:      pick(t.FirstJoin, d.FirstJoin),
		Ring:           pick(t.Ring, d.Ring),
		Join:           pick(t.Join, d.Join),
		LeaveConfirm:   pick(t.LeaveConfirm, d.LeaveConfirm),
		Grace:          pick(t.Grace, d.Grace),
		TokenTTL:       pick(t.TokenTTL, d.TokenTTL),
		ClientSlack:    pick(t.ClientSlack, d.ClientSlack),
		RoomTTLDM:      pick(t.RoomTTLDM, d.RoomTTLDM),
		RoomTTLGroup:   pick(t.RoomTTLGroup, d.RoomTTLGroup),
		ScanEvery:      pick(t.ScanEvery, d.ScanEvery),
		Reconcile:      pick(t.Reconcile, d.Reconcile),
		PresenceGrace:  pick(t.PresenceGrace, d.PresenceGrace),
		SnapshotGiveUp: pick(t.SnapshotGiveUp, d.SnapshotGiveUp),
	}
}
