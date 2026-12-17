package service

import (
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// Service holds the repo of each table (transactions are explicitly
// BeginTransaction / Commit in the service, and repo methods carry tx).
type Service struct {
	CallRepo       *repo.Call
	SlotRepo       *repo.CallActiveSlot
	TransitionRepo *repo.CallStateTransition
	SessionRepo    *repo.CallSession
	InviteRepo     *repo.CallInvite
	WebhookRepo    *repo.CallWebhookEvent
	RoomDeleteRepo *repo.CallRoomDeleteTask
	NostrTaskRepo  *repo.CallNostrPublishTask

	provider mediaprovider.Adapter
	events   EventSink
	conv     Conversation
	nostr    NostrPublisher
	devices  DeviceDirectory // may be nil: the ring-status hint is then never given
	timers   call.Timers
	groupMax int
	now      func() time.Time

	// hintVerifyDelay > 0: a joined-hint is not verified synchronously; the snapshot (Stream) is queried only if the call still has not advanced after this delay.
	hintVerifyDelay time.Duration
	// preciseLeaveConfirm: after the 1v1 leave confirmation deadline is written, a timer is set on this instance to trigger the final judgement directly,
	// without waiting for the next 5s scan round. The scan remains the fallback (process restart / lost timer / multiple instances).
	preciseLeaveConfirm bool
	// leaveConfirmTrustDB: when the leave confirmation expires and the database already has an expected participant who left and has no session still in the room, the snapshot is not queried
	// (see config.Media.LeaveConfirmTrustDB).
	leaveConfirmTrustDB bool

	hintMu     sync.Mutex
	hintFlight map[string]bool      // joined-hint single-flight
	hintCount  map[string]hintQuota // joined-hint rate limit per call (deleted on terminal state + TTL sweep)
	snapFailMu sync.Mutex
	snapFails  map[string]snapFailure // records of failed provider queries in the final judgement on expiry (this instance only, used for logs only)
	inviteMu   sync.Mutex
	inviteHits map[string][]time.Time // group invitation rate limit (single-instance in-memory implementation; with several instances the threshold is roughly multiplied)
	createMu   sync.Mutex
	createHits map[string][]time.Time // call creation rate limit (same as above, a single-instance implementation)

	// When awake is non-nil, a recipient device fetching the active snapshot is recorded as "this call is awake", and the cancel VoIP push skips it accordingly (moss.PushIOSCancelSkipAwake).
	awake VoipRungStore
	// ringAlerts records the callee devices reporting "not alerted" ([API-008]) and the caller -> callee hint quota;
	// nil = not recorded, and the caller always gets the plain timeout.
	ringAlerts RingAlertStore
	// notAlertedHintWindow: for the same caller and callee, the caller's call.end carries the calleeNotAlerted mark at most once within this window.
	notAlertedHintWindow time.Duration
}

type Repos struct {
	Call       *repo.Call
	Slot       *repo.CallActiveSlot
	Transition *repo.CallStateTransition
	Session    *repo.CallSession
	Invite     *repo.CallInvite
	Webhook    *repo.CallWebhookEvent
	RoomDelete *repo.CallRoomDeleteTask
	NostrTask  *repo.CallNostrPublishTask
}

type Options struct {
	Repos        Repos
	Provider     mediaprovider.Adapter
	Devices      DeviceDirectory
	Events       EventSink
	Conversation Conversation
	Nostr        NostrPublisher
	Timers       call.Timers
	GroupMax     int
	// HintVerifyDelay: see Service.hintVerifyDelay; 0 = verify synchronously.
	HintVerifyDelay time.Duration
	// PreciseLeaveConfirm: see Service.preciseLeaveConfirm; false = rely on the scan only (the default in unit tests).
	PreciseLeaveConfirm bool
	// LeaveConfirmTrustDB: see Service.leaveConfirmTrustDB; false = always query the snapshot on expiry (the original behaviour).
	LeaveConfirmTrustDB bool
	// AwakeMarks: see Service.awake; nil = not recorded (switch off / the default in unit tests).
	AwakeMarks VoipRungStore
	// RingAlerts: see Service.ringAlerts; nil = not recorded (Redis not configured / the default in unit tests).
	RingAlerts RingAlertStore
	// NotAlertedHintWindow: see Service.notAlertedHintWindow; <= 0 takes defaultNotAlertedHintWindow (24h).
	NotAlertedHintWindow time.Duration
	Now                  func() time.Time
}

func New(o Options) *Service {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.GroupMax <= 0 {
		o.GroupMax = 15 // product limit (the client allows selecting at most 15 people)
	}
	if o.NotAlertedHintWindow <= 0 {
		o.NotAlertedHintWindow = defaultNotAlertedHintWindow
	}
	return &Service{
		CallRepo:            o.Repos.Call,
		SlotRepo:            o.Repos.Slot,
		TransitionRepo:      o.Repos.Transition,
		SessionRepo:         o.Repos.Session,
		InviteRepo:          o.Repos.Invite,
		WebhookRepo:         o.Repos.Webhook,
		RoomDeleteRepo:      o.Repos.RoomDelete,
		NostrTaskRepo:       o.Repos.NostrTask,
		provider:            o.Provider,
		events:              o.Events,
		conv:                o.Conversation,
		nostr:               o.Nostr,
		devices:             o.Devices,
		timers:              o.Timers.OrDefaults(),
		groupMax:            o.GroupMax,
		now:                 o.Now,
		hintVerifyDelay:     o.HintVerifyDelay,
		preciseLeaveConfirm: o.PreciseLeaveConfirm,
		leaveConfirmTrustDB: o.LeaveConfirmTrustDB,
		hintFlight:          map[string]bool{},
		hintCount:           map[string]hintQuota{},
		snapFails:           map[string]snapFailure{},
		inviteHits:          map[string][]time.Time{},
		createHits:          map[string][]time.Time{},
		awake:               o.AwakeMarks,
		ringAlerts:          o.RingAlerts,

		notAlertedHintWindow: o.NotAlertedHintWindow,
	}
}

// Result is a successful response. Raw is the already serialized data JSON, which the controller writes out directly.
type Result struct {
	Data map[string]any
	Raw  []byte
}

func newResult(data map[string]any) (*Result, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	return &Result{Data: data, Raw: raw}, nil
}

func internalErr(err error) *xerror.BizError {
	e := xerror.Errf(xerror.CodeInternalError, "internal error: "+err.Error())
	e.Cause = err
	return e
}

// Idempotency: the client sends no idempotency key, and everything is derived by the server from persisted business facts (idempotency convention of the API definition).
//
//	POST /calls    1v1 looks at caller_device_id + peer + state (self-collision reuse); group looks at uk_calls_active_group
//	POST /accept   1v1 looks at accepted_device_id (window see AcceptCall); a repeated group join only re-signs the credentials
//	POST /end      absorbed by the terminal state
//	POST /invite   members already in the room or with an unexpired invitation are skipped
//
// None of these write operations is cumulative: creating takes the unique slot, accepting is a CAS, ending is absorbed by the terminal state,
// and joining issues credentials, so repeating one gives the same result as executing it once. Request-level idempotency is really needed for operations like "charging",
// and this service has none.
//
// creationLease is the only part that must be expressed explicitly: after POST /calls commits the call row it has to create the room at the provider,
// and during that time the result is undetermined. Lease valid -> a resend returns CALL_CREATING; after the lease is explicitly released or expires (process crash)
// -> a conditional update ensures that only one resend takes over and continues.
const creationLease = 15 * time.Second

const (
	// rateWindow is the sliding window of the rate limit.
	rateWindow = time.Minute
	// createRateLimit is the maximum number of call creations per person per window (a value that does not hurt
	// normal redialling but stops flooding).
	createRateLimit = 10
)

// releaseCreationLease releases the lease: when room creation fails it is released immediately, so the next resend of the client can take over at once
// instead of just waiting 15s. A failure is only logged: the lease expiry itself is the fallback.
func (s *Service) releaseCreationLease(ctx *apicontext.ApiContext, callID string) {
	if err := s.CallRepo.ReleaseCreationLease(ctx, nil, callID); err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", callID)).
			Warnf("[Call] release creation lease failed: %s", log.SafeErr(err))
	}
}

// credentialData is the common part of the credential response.
//
// It **does not contain roomExpAt** (decided by the contract): roomExpAt is the upper limit of the product maximum call duration, and before connection it has
// no UI use: the deadline a client should care about during creation and accepting is joinDeadlineAt (1v1 creation also carries
// ringDeadlineAt; a call will most likely converge by the server deadline long before the upper limit is reached). When needed it is obtained through the active snapshot;
// the group /accept adds it separately (when a member joins the call is already in progress and the duration display needs it).
//
// mediaProvider / mediaConfig: the client picks its native media implementation by mediaProvider, and mediaConfig
// carries the additional public parameters needed to join the room. Both are **appended fields**; roomUrl /
// token remain non-empty as before, and the contract for those two fields is unchanged.
func credentialData(c *call.Call, cred mediaprovider.Credential, ver int64) map[string]any {
	data := map[string]any{
		"callId":       c.CallID,
		"chatType":     c.CallType.ChatType(),
		"state":        c.State,
		"stateVersion": ver,
		"isVideo":      c.IsVideo,
		"roomUrl":      cred.RoomURL,
		"token":        cred.Token,
	}
	if cred.Provider != "" {
		data["mediaProvider"] = cred.Provider
	}
	if len(cred.Config) > 0 {
		data["mediaConfig"] = cred.Config
	}
	return data
}

// credentialTTL is the validity of an issued credential: a provider that implements CredentialTTLPolicy (Stream) uses its rule
// (signed up to the room lifetime roomExpAtMS), otherwise the domain default Timers.TokenTTL applies.
func (s *Service) credentialTTL(roomExpAtMS int64) time.Duration {
	if p, ok := s.provider.(mediaprovider.CredentialTTLPolicy); ok {
		return p.CredentialTTL(time.UnixMilli(roomExpAtMS), s.timers.TokenTTL)
	}
	return s.timers.TokenTTL
}

// ChatType is the conversation type given explicitly by the client (chatType of the API-001 request body).
// The server no longer looks the type up: a call is started from a chat page, and whether it is a single or group chat is already determined when the page is opened;
// a false claim grants no permission either: the group path still goes through the IsGroupMember check.
type ChatType int

const (
	ChatTypeDM    ChatType = 1
	ChatTypeGroup ChatType = 2
)

func (t ChatType) Valid() bool { return t == ChatTypeDM || t == ChatTypeGroup }

// CreateCall creates a 1v1 or group call (API-001).
// conversationID is the peer pubkey for 1v1 and the groupId for a group.
func (s *Service) CreateCall(ctx *apicontext.ApiContext, actor Actor, chatType ChatType,
	conversationID string, isVideo bool, invitees []string, names ...PushNames) (*Result, *xerror.BizError) {
	n := firstNames(names)
	if !chatType.Valid() {
		return nil, xerror.Errf(xerror.CodeInvalidParam, "invalid chatType")
	}
	// Call creation rate limit (BE-004 in the response-code document). A busy rejection writes a call record and sends a Nostr event,
	// and without this gate redialling a busy user N times would mean N records + N relay events + N toasts.
	if !s.allowCreate(actor.Pubkey) {
		return nil, xerror.Errf(xerror.CodeCallRateLimited, "call create rate limited")
	}
	if chatType == ChatTypeGroup {
		return s.createGroup(ctx, actor, conversationID, conversationID, isVideo, invitees, n)
	}
	return s.createDM(ctx, actor, conversationID, conversationID, isVideo, true, n)
}

// The idempotency anchor of createDM is the **unique index on active slots**, not an idempotency key: after a crash a redial hits the slot
// occupied by itself, and dmSlotConflict routes it to self-collision reuse. This behaves the same as the idempotency-key version, but saves
// one table, a mandatory header and a set of client calling disciplines.
//
// allowRedial: whether "a redial from the same device may end its own old call that is still ringing" is allowed (see dmSlotConflict).
// After the old call is ended it re-enters once with false, which guarantees that each request ends at most one call and never loops.
func (s *Service) createDM(ctx *apicontext.ApiContext, actor Actor, conversationID, callee string, isVideo, allowRedial bool, n PushNames) (*Result, *xerror.BizError) {
	now := s.now()
	// The busy decision spans conversation types ("in a call" makes no difference between private and group chats), while the active slot only constrains 1v1
	// calls: when the callee is in a group call the slot is empty, and without this extra check the phone would ring as usual for 45s and end as unanswered.
	//
	// ⚠️ The caller self-check and the callee pre-check are done only when there is **no 1v1 slot**: the case with a slot is left to the slot conflict
	// routing. Otherwise a mutual dial ("the peer is calling me") would first be judged busy (criterion 2 matches exactly) and CALL_GLARE_LOST
	// could never be returned. The caller comes before the callee: if the caller cannot dial, no busy record + toast should be left for the other party.
	//
	// "No slot" and the following busy query are not atomic: the peer's mutual-dial call may commit exactly between the two steps
	// (the peer's call is in CREATING, and the losing side gets 8601). So if the occupying call matched by the busy
	// query is exactly "the peer is calling me", it is still returned as a lost mutual dial with 8613
	// (mutual dialling takes priority over busy).
	if _, err := s.SlotRepo.CallIDOfUser(ctx, nil, actor.Pubkey); errors.Is(err, repo.ErrNotFound) {
		if be := s.rejectIfActorBusy(ctx, nil, "", actor); be != nil {
			if glare := s.glareCall(ctx, be.CallID, actor.Pubkey, callee); glare != nil {
				return nil, xerror.Errf(xerror.CodeCallGlareLost, "glare lost (busy race)").WithCall(glare)
			}
			return nil, be
		}
	}
	if _, err := s.SlotRepo.CallIDOfUser(ctx, nil, callee); errors.Is(err, repo.ErrNotFound) {
		if occ := s.busyAmong(ctx, nil, "", []string{callee})[callee]; occ != "" {
			// The same race window as above: the peer's mutual-dial call committed after the caller self-check above. No busy record
			// + toast must be written, because that call is the peer calling me.
			if glare := s.glareCall(ctx, occ, actor.Pubkey, callee); glare != nil {
				return nil, xerror.Errf(xerror.CodeCallGlareLost, "glare lost (busy race)").WithCall(glare)
			}
			return s.rejectBusy(ctx, actor, callee, isVideo, now)
		}
	}
	c := &call.Call{
		CallID:             uuid.NewString(), // also the provider room name and the CallKit uuid
		CallType:           call.CallTypeOneToOne,
		ConversationID:     conversationID,
		State:              call.StateCreating,
		StateVersion:       1,
		CallerPubkey:       actor.Pubkey,
		CalleePubkey:       callee,
		CallerDeviceID:     actor.DeviceID,
		CallerName:         n.Username,
		IsVideo:            isVideo,
		RoomExpAt:          now.Add(s.timers.RoomTTLDM).UnixMilli(),
		CreatingDeadlineAt: now.Add(s.timers.Creating).UnixMilli(),
		CreationLeaseUntil: now.Add(creationLease).UnixMilli(),
	}
	users := []string{actor.Pubkey, callee}
	sort.Strings(users)

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }() // after a commit the rollback is a harmless no-op

	if err := s.CallRepo.Insert(ctx, tx, c, now); err != nil {
		return nil, internalErr(err)
	}
	if err := s.SlotRepo.Insert(ctx, tx, c.CallID, users); err != nil {
		_ = tx.Rollback()
		if repo.IsUniqueViolation(err, "") {
			return s.dmSlotConflict(ctx, actor, conversationID, callee, isVideo, allowRedial, n)
		}
		return nil, internalErr(err)
	}
	if err := s.insertTransition(ctx, tx, c.CallID, 1, "", call.StateCreating, "create",
		call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
		return nil, internalErr(err)
	}
	if err := tx.Commit(); err != nil {
		if repo.IsUniqueViolation(err, "") {
			return s.dmSlotConflict(ctx, actor, conversationID, callee, isVideo, allowRedial, n)
		}
		return nil, internalErr(err)
	}

	// CREATING is persisted -> create the room (the only client path that still waits for the provider).
	// Fresh: this request has just inserted this callId and holds the creation lease, so the provider cannot already have a room with the same name.
	room, err := s.provider.CreateRoom(ctx, mediaprovider.RoomSpec{
		Name: c.CallID, MaxParticipants: 2,
		ExpiresAt: time.UnixMilli(c.RoomExpAt), UniqueUserIDs: true,
		IsVideo: c.IsVideo, Members: []string{actor.Pubkey, callee}, Fresh: true,
	})
	if err != nil {
		// Result undetermined: stay in CREATING and let the creation convergence deadline decide (the room creation is not retried blindly).
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", c.CallID)).
			Warnf("[Call] create room failed, keep CREATING: %s", log.SafeErr(err))
		s.releaseCreationLease(ctx, c.CallID)
		return nil, xerror.Errf(xerror.CodeCallCreating, "room creation in progress").WithCall(c)
	}

	r, bizErr := s.promoteDMAndIssue(ctx, actor, room)
	if bizErr != nil {
		s.releaseCreationLease(ctx, c.CallID)
	}
	return r, bizErr
}

// promoteDMAndIssue: CREATING -> CALLER_JOINING + sign the caller credentials locally.
// room carries the join URL given by the provider adapter, which is stored in calls.room_url here.
func (s *Service) promoteDMAndIssue(ctx *apicontext.ApiContext, actor Actor, room mediaprovider.RoomRef) (*Result, *xerror.BizError) {
	now := s.now()
	callID, roomURL := room.Name, room.URL
	firstJoin := now.Add(s.timers.FirstJoin)

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil {
		return nil, internalErr(err)
	}
	switch c.State {
	case call.StateCreating:
		ver, ok, err := s.CallRepo.PromoteCreatingDM(ctx, tx, callID, roomURL, firstJoin, now)
		if err != nil {
			return nil, internalErr(err)
		}
		if !ok {
			return nil, internalErr(errConcurrent)
		}
		if err := s.insertTransition(ctx, tx, callID, ver, call.StateCreating, call.StateCallerJoining,
			"room_ready", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
			return nil, internalErr(err)
		}
		c.State, c.StateVersion, c.RoomURL = call.StateCallerJoining, ver, roomURL
		c.FirstJoinDeadlineAt = firstJoin.UnixMilli()
	case call.StateCallerJoining:
		// The resend arrives when the call has already advanced: just re-sign the credentials, without repeating the transition.
	default:
		return nil, xerror.Errf(xerror.CodeCallStateInvalid, "call no longer creatable").WithCall(c)
	}

	// On the resend branch room.URL may be empty (promote was not taken), so the value on the row always prevails.
	cred, err := s.provider.IssueCredential(ctx, mediaprovider.RoomRef{Name: callID, URL: c.RoomURL},
		c.CallerPubkey, s.credentialTTL(c.RoomExpAt))
	if err != nil {
		return nil, internalErr(err)
	}
	data := credentialData(c, cred, c.StateVersion)
	data["joinDeadlineAt"] = s.clientDeadline(c.FirstJoinDeadlineAt)
	// Ringing starts only when the caller has joined the room and the call is activated to RINGING (activation + Ring decides MISSED), so there is no
	// real deadline yet: it is taken as "activated at the join deadline", i.e. FirstJoinDeadlineAt + Ring, plus the 15s client margin,
	// and is used only by the client as a fallback to decide when to stop waiting. Activation does not look at the join deadline, as long as the call is still CALLER_JOINING:
	// it can still be activated after the deadline and before the next expiry scan (ScanEvery), and the margin mostly absorbs this stretch; when provider queries
	// keep failing the scan retries until SnapshotGiveUp after the deadline, and a call activated in that period has a server deadline later than this value.
	// The client goes by call.end (CreateCallData.ringDeadlineAt in the API definition).
	data["ringDeadlineAt"] = s.createRingDeadline(c.FirstJoinDeadlineAt)
	r, err := newResult(data)
	if err != nil {
		return nil, internalErr(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, internalErr(err)
	}
	return r, nil
}

// ringDeadlineSlack is the margin of the ringDeadlineAt sent to clients over the deadline the server judges by. ringDeadlineAt is only a
// client fallback (stop waiting / stop the local ringtone) and does not necessarily relate to ringing: the server judges unanswered by Ring (45s) and at that time ends with call.end /
// the cancel push. The create response (createRingDeadline) and the incoming-call event / push / active snapshot (snapshotOf) use the same basis.
const ringDeadlineSlack = 15 * time.Second

// createRingDeadline is used only for the create response (including resends): first join deadline + ring duration + margin (ringDeadlineSlack).
// The real server ringing deadline is still computed at activation (activation + Ring) without the margin.
func (s *Service) createRingDeadline(firstJoinDeadlineMS int64) int64 {
	return firstJoinDeadlineMS + s.timers.Ring.Milliseconds() + ringDeadlineSlack.Milliseconds()
}

// clientDeadline converts the server join decision deadline into the deadline sent to clients: **server value + 5s**.
//
// The 5s is deliberate. The client uses it only to decide "when to stop waiting", and the margin guarantees the client never gives up
// before the server and declares dead a call the server is still advancing. When you see "server 20s, client 25s"
// do not "fix" it as a bug (CreateCallData.joinDeadlineAt in the API definition).
func (s *Service) clientDeadline(serverDeadlineMS int64) int64 {
	if serverDeadlineMS <= 0 {
		return 0
	}
	return serverDeadlineMS + s.timers.ClientSlack.Milliseconds()
}

// dmSlotConflict classifies a slot conflict:
// lost mutual dial -> CALL_GLARE_LOST; same caller + same callee + same device + creation phase -> self-collision reuse;
// same caller + same callee + same device + RINGING -> end the old call, then create a new one (redial from the same device); anything else -> busy.
func (s *Service) dmSlotConflict(ctx *apicontext.ApiContext, actor Actor, conversationID, callee string,
	isVideo, allowRedial bool, n PushNames) (*Result, *xerror.BizError) {
	mine, errMine := s.slotCall(ctx, actor.Pubkey)
	if errMine == nil && mine != nil {
		// Mutual dial: in the call occupying the slot, caller and callee are exactly the reverse of this request, so it is the call the peer placed to me.
		// This is not "the other party is busy" and has its own code; the client has no branch for it (drop the outgoing-call UI, keep the incoming-call ringing,
		// show no busy notice), and it need not guess whether the device has an incoming-call UI: while the incoming call has not yet arrived that guess is always wrong.
		if isGlare(mine, actor.Pubkey, callee) {
			return nil, xerror.Errf(xerror.CodeCallGlareLost, "glare lost").WithCall(mine)
		}
		ownSameDevice := mine.CallerPubkey == actor.Pubkey && mine.CalleePubkey == callee &&
			mine.CallerDeviceID == actor.DeviceID
		if ownSameDevice && (mine.State == call.StateCreating || mine.State == call.StateCallerJoining) {
			return s.reuseOwnDM(ctx, actor, mine)
		}
		if ownSameDevice && mine.State == call.StateRinging && allowRedial {
			// Redial from the same device: the caller process was killed while ringing and redials the same person right after restarting.
			// The caller of the old call is no longer in the room (or about to be judged as left), and the server has to wait for the SFU to judge the leave + LeaveConfirm
			// before converging to caller_left (about 22s on Stream), during which every redial would get 8601 while the callee rings in an empty room.
			// One device can have only one outgoing call at a time, so the new redial is the user's intent: the old call is ended as cancelled
			// by the caller (the same terminal state CANCELED + cancel as /end while ringing), and the new call is created as usual.
			// Only caller_device_id counts: calls of other devices of the same account are unaffected (still 8601).
			// The old call is not reused: an old RINGING call may already have a LeaveConfirm in flight and the callee may already be ringing for the old call;
			// creating a new one keeps the client contract exactly the same as a normal start (CALLER_JOINING + a new callId).
			if be := s.endOwnRingingForRedial(ctx, actor, mine.CallID); be != nil {
				return nil, be
			}
			return s.createDM(ctx, actor, conversationID, callee, isVideo, false, n)
		}
		return nil, xerror.Errf(xerror.CodeCallerBusy, "caller busy").WithCall(mine)
	}
	their, errTheir := s.slotCall(ctx, callee)
	if errTheir == nil && their != nil {
		return s.rejectBusy(ctx, actor, callee, isVideo, s.now())
	}
	// Released at the moment of the conflict (the peer has just reached a terminal state): let the client resend.
	return nil, xerror.Errf(xerror.CodeCallCreating, "transient slot conflict, retry")
}

// isGlare: whether c is exactly a non-terminal 1v1 call "placed by the peer (callee) to me (actor)", i.e. the mutual-dial decision.
func isGlare(c *call.Call, actor, callee string) bool {
	return c != nil && c.CallType == call.CallTypeOneToOne && !c.State.Terminal() &&
		c.CallerPubkey == callee && c.CalleePubkey == actor
}

// glareCall: if the occupying call occID matched by the busy query is the mutual-dial one, return it; otherwise nil.
// If it cannot be read it is treated as not a mutual dial (the original busy conclusion is kept).
func (s *Service) glareCall(ctx *apicontext.ApiContext, occID, actor, callee string) *call.Call {
	if occID == "" {
		return nil
	}
	c, err := s.CallRepo.Get(ctx, nil, occID)
	if err != nil || !isGlare(c, actor, callee) {
		return nil
	}
	return c
}

// endOwnRingingForRedial: on a redial from the same device, ends my own old call that is still ringing (terminal state CANCELED + cancel,
// transition audit reason = caller_redial). Under the lock it re-checks "still RINGING with the same caller and device"; if the state
// has changed in the meantime (answered / terminal) it is left alone: answered -> 8601 (that call is really in progress); terminal -> left to the retried creation.
//
// Events: all devices of both parties receive call.end (the callee stops the old ringing), and **no missed-call notice is sent**: the caller is calling them again right away,
// and a "missed call from X" push would contradict the new incoming call that follows. The call record is kept as usual (it reached RINGING -> canceled),
// the same number of records as the old path (waiting for caller_left to converge) leaves.
func (s *Service) endOwnRingingForRedial(ctx *apicontext.ApiContext, actor Actor, callID string) *xerror.BizError {
	now := s.now()
	var p pending
	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil {
		return internalErr(err)
	}
	if c.State.Terminal() {
		return nil
	}
	if c.State != call.StateRinging || c.CallerPubkey != actor.Pubkey || c.CallerDeviceID != actor.DeviceID {
		return xerror.Errf(xerror.CodeCallerBusy, "caller busy").WithCall(c)
	}
	t := termination{to: call.StateCanceled, reason: call.ReasonCancel, note: "caller_redial",
		source: call.SourceAPI, actorPk: actor.Pubkey, actorDv: actor.DeviceID}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil {
		return internalErr(err)
	}
	if !ok {
		return internalErr(errConcurrent)
	}
	p.add([]string{c.CallerPubkey, c.CalleePubkey}, "", evEnd(c, call.StateCanceled, ver, now.UnixMilli(), snapView{}))
	// The old call was in RINGING before (guarded above): the callee devices are ringing -> cancel push
	addRingCancel(&p, []string{c.CalleePubkey}, "", c, call.StateCanceled, ver, now.UnixMilli(), snapView{})
	if err := tx.Commit(); err != nil {
		return internalErr(err)
	}
	log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", callID)).
		Infof("[Call] ringing call canceled by same-device redial")
	s.flush(ctx, &p)
	return nil
}

// rejectIfActorBusy: the initiator itself is busy -> CALLER_BUSY, with data carrying the occupying call (the unified criteria
// apply symmetrically to caller and callee; shared by 1v1 and group start). excludeCallID excludes the call this operation belongs to.
// If the occupying call cannot be read it is still rejected, just without data: the busy decision itself already holds.
func (s *Service) rejectIfActorBusy(ctx *apicontext.ApiContext, tx *ent_call.Tx, excludeCallID string, actor Actor) *xerror.BizError {
	occ := s.busyAmong(ctx, tx, excludeCallID, []string{actor.Pubkey})[actor.Pubkey]
	if occ == "" {
		return nil
	}
	be := xerror.Errf(xerror.CodeCallerBusy, "caller busy")
	if c, err := s.CallRepo.Get(ctx, tx, occ); err == nil {
		be = be.WithCall(c)
	}
	return be
}

// rejectBusy: the other party is in a call, so the call fails on the spot, but **a trace must be left** (the busy message).
//
// A terminal call row (MISSED + busy) is written and put in the Nostr publish queue: the p tags of the 1v1 record carry both
// pubkeys, so **one event enters the timelines of both parties** and each side renders "the other party is busy" and
// "busy, unanswered". If this call were simply rolled back, nothing would be left in either conversation.
//
// This call is born terminal: it takes no active slot, creates no room and writes no deadline, so the scanner and the active snapshot
// naturally never see it.
func (s *Service) rejectBusy(ctx *apicontext.ApiContext, actor Actor, callee string, isVideo bool,
	now time.Time) (*Result, *xerror.BizError) {
	c := &call.Call{
		CallID:         uuid.NewString(),
		CallType:       call.CallTypeOneToOne,
		ConversationID: callee,
		State:          call.StateMissed,
		StateVersion:   1,
		CallerPubkey:   actor.Pubkey,
		CalleePubkey:   callee,
		CallerDeviceID: actor.DeviceID,
		IsVideo:        isVideo,
		RoomExpAt:      now.UnixMilli(), // there is no room; only to occupy a non-null column
		EndedAt:        now.UnixMilli(),
		EndReason:      call.ReasonBusy,
	}

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := s.CallRepo.Insert(ctx, tx, c, now); err != nil {
		return nil, internalErr(err)
	}
	if err := s.insertTransition(ctx, tx, c.CallID, 1, "", call.StateMissed, string(call.ReasonBusy),
		call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
		return nil, internalErr(err)
	}
	if err := s.NostrTaskRepo.Enqueue(ctx, tx, c.CallID, call.RecordEnded, now); err != nil {
		return nil, internalErr(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, internalErr(err)
	}

	// Immediate notice for the callee side: the call was rejected on the spot and they receive no EV-001.
	key := ToastCalleeVoiceRequest
	if isVideo {
		key = ToastCalleeVideoRequest
	}
	s.events.Deliver(ctx, Delivery{
		Targets: []string{callee},
		Event:   evToast(c.CallID, key, now.UnixMilli(), map[string]any{"callerPubkey": actor.Pubkey}),
	})
	// The data carries **this busy unanswered call**, not the call the callee is in: the caller is neither a participant of the latter
	// nor able to converge on it, and returning it would let anyone observe when the other party's calls start and end by polling with redials.
	return nil, xerror.Errf(xerror.CodeCalleeBusy, "callee busy").WithCall(c)
}

// allowCreate: a call creation rate limit of createRateLimit per person per minute (single-instance in-memory implementation,
// with several instances the threshold is roughly multiplied, the same basis as the group invitation rate limit).
func (s *Service) allowCreate(pubkey string) bool {
	now := s.now()
	s.createMu.Lock()
	defer s.createMu.Unlock()
	hits := s.createHits[pubkey]
	fresh := hits[:0]
	for _, t := range hits {
		if now.Sub(t) < rateWindow {
			fresh = append(fresh, t)
		}
	}
	if len(fresh)+1 > createRateLimit {
		s.createHits[pubkey] = fresh
		return false
	}
	s.createHits[pubkey] = append(fresh, now)
	return true
}

// slotCall returns the call occupying the 1v1 slot of a user.
func (s *Service) slotCall(ctx *apicontext.ApiContext, userPubkey string) (*call.Call, error) {
	callID, err := s.SlotRepo.CallIDOfUser(ctx, nil, userPubkey)
	if err != nil {
		return nil, err
	}
	return s.CallRepo.Get(ctx, nil, callID)
}

// reuseOwnDM: self-collision reuse after a crash: reset the first-join window and re-sign the credentials.
// The creation continuation lease takes effect here: an unexpired lease means the first request is still calling the provider, so the client is made to wait instead of
// creating the room once more concurrently.
func (s *Service) reuseOwnDM(ctx *apicontext.ApiContext, actor Actor, c *call.Call) (*Result, *xerror.BizError) {
	now := s.now()
	if c.RoomURL == "" && c.CreationLeaseUntil > now.UnixMilli() {
		return nil, xerror.Errf(xerror.CodeCallCreating, "room creation in progress").WithCall(c)
	}
	roomURL := c.RoomURL
	if roomURL == "" {
		// The lease has expired -> this request takes over and continues. CreateRoom uses call_id as the room name,
		// and a repeated call converges on the same room through the idempotent room creation of the provider (Stream GetOrCreate).
		taken, err := s.CallRepo.TakeCreationLease(ctx, nil, c.CallID, now, now.Add(creationLease))
		if err != nil {
			return nil, internalErr(err)
		}
		if !taken {
			return nil, xerror.Errf(xerror.CodeCallCreating, "room creation in progress").WithCall(c)
		}
		room, err := s.provider.CreateRoom(ctx, mediaprovider.RoomSpec{
			Name: c.CallID, MaxParticipants: 2,
			ExpiresAt: time.UnixMilli(c.RoomExpAt), UniqueUserIDs: true,
			IsVideo: c.IsVideo, Members: []string{c.CallerPubkey, c.CalleePubkey},
		})
		if err != nil {
			s.releaseCreationLease(ctx, c.CallID)
			return nil, xerror.Errf(xerror.CodeCallCreating, "room creation in progress").WithCall(c)
		}
		roomURL = room.URL
	}
	firstJoin := now.Add(s.timers.FirstJoin)

	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return nil, internalErr(err)
	}
	defer func() { _ = tx.Rollback() }()

	locked, err := s.CallRepo.Lock(ctx, tx, c.CallID)
	if err != nil {
		return nil, internalErr(err)
	}
	if locked.State != call.StateCreating && locked.State != call.StateCallerJoining {
		return nil, xerror.Errf(xerror.CodeCallerBusy, "caller busy").WithCall(locked)
	}
	if locked.State == call.StateCreating {
		ver, ok, err := s.CallRepo.PromoteCreatingDM(ctx, tx, c.CallID, roomURL, firstJoin, now)
		if err != nil {
			return nil, internalErr(err)
		}
		if !ok {
			return nil, internalErr(errConcurrent)
		}
		if err := s.insertTransition(ctx, tx, c.CallID, ver, call.StateCreating, call.StateCallerJoining,
			"room_ready", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
			return nil, internalErr(err)
		}
		locked.State, locked.StateVersion, locked.RoomURL = call.StateCallerJoining, ver, roomURL
	} else {
		ver, ok, err := s.CallRepo.ReissueFirstJoinWindow(ctx, tx, c.CallID, firstJoin, now)
		if err != nil {
			return nil, internalErr(err)
		}
		if !ok {
			return nil, internalErr(errConcurrent)
		}
		if err := s.insertTransition(ctx, tx, c.CallID, ver, locked.State, locked.State,
			"reissue_first_join", call.SourceAPI, actor.Pubkey, actor.DeviceID, "", now); err != nil {
			return nil, internalErr(err)
		}
		locked.StateVersion = ver
	}
	locked.FirstJoinDeadlineAt = firstJoin.UnixMilli()

	cred, err := s.provider.IssueCredential(ctx, mediaprovider.RoomRef{Name: c.CallID, URL: locked.RoomURL},
		actor.Pubkey, s.credentialTTL(locked.RoomExpAt))
	if err != nil {
		return nil, internalErr(err)
	}
	data := credentialData(locked, cred, locked.StateVersion)
	data["joinDeadlineAt"] = s.clientDeadline(locked.FirstJoinDeadlineAt)
	data["ringDeadlineAt"] = s.createRingDeadline(locked.FirstJoinDeadlineAt)
	r, err := newResult(data)
	if err != nil {
		return nil, internalErr(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, internalErr(err)
	}
	return r, nil
}

// errConcurrent: the conditional update still affects 0 rows under the lock; theoretically unreachable, kept as a defence.
var errConcurrent = concurrentErr{}

type concurrentErr struct{}

func (concurrentErr) Error() string { return "concurrent state change under lock" }
