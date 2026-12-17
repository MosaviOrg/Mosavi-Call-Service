package repo

import (
	"maps"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	entcall "github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call/callactiveslot"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// Call is the data access of the calls table (the main state-machine table: every state advance is a conditional update).
type Call struct {
	db *infra.CallClient
}

func NewCall(db *infra.CallClient) *Call {
	return &Call{db: db}
}

func (repo *Call) BeginTransaction(ctx *apicontext.ApiContext) (*ent_call.Tx, error) {
	return repo.db.BeginTransaction(ctx)
}

func (repo *Call) client(tx *ent_call.Tx) *ent_call.CallClient {
	if tx != nil {
		return tx.Call
	}
	return repo.db.Call
}

// ---------- reads ----------

func (repo *Call) Get(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) (*call.Call, error) {
	e, err := repo.client(tx).Get(ctx, callID)
	if err != nil {
		return nil, notFound(err)
	}
	return fromEnt(e), nil
}

// Lock takes a row lock on the call (concurrent webhooks / APIs / scans of the same call are serialized by it).
func (repo *Call) Lock(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) (*call.Call, error) {
	e, err := repo.client(tx).Query().Where(entcall.ID(callID)).ForUpdate().Only(ctx)
	if err != nil {
		return nil, notFound(err)
	}
	return fromEnt(e), nil
}

// ActiveOfGroup reads the active call of a group (the row matching the partial unique index uk_calls_active_group).
func (repo *Call) ActiveOfGroup(ctx *apicontext.ApiContext, tx *ent_call.Tx, groupID string) (*call.Call, error) {
	e, err := repo.client(tx).Query().
		Where(entcall.GroupIDEQ(groupID), entcall.StateIn(activeStates...)).
		Only(ctx)
	if err != nil {
		return nil, notFound(err)
	}
	return fromEnt(e), nil
}

// ---------- create ----------

func (repo *Call) Insert(ctx *apicontext.ApiContext, tx *ent_call.Tx, v *call.Call, now time.Time) error {
	create := repo.client(tx).Create().
		SetID(v.CallID).
		SetCallType(string(v.CallType)).
		SetConversationID(v.ConversationID).
		SetState(string(v.State)).
		SetStateVersion(v.StateVersion).
		SetCallerPubkey(v.CallerPubkey).
		SetIsVideo(v.IsVideo).
		SetCallerName(v.CallerName).
		SetGroupName(v.GroupName).
		SetRoomExpAt(v.RoomExpAt).
		SetStateChangedAt(ms(now))
	if v.GroupID != "" {
		create.SetGroupID(v.GroupID)
	}
	if v.CalleePubkey != "" {
		create.SetCalleePubkey(v.CalleePubkey)
	}
	if v.CallerDeviceID != "" {
		create.SetCallerDeviceID(v.CallerDeviceID)
	}
	if v.CreatingDeadlineAt != 0 {
		create.SetCreatingDeadlineAt(v.CreatingDeadlineAt)
	}
	if v.CreationLeaseUntil != 0 {
		create.SetCreationLeaseUntil(v.CreationLeaseUntil)
	}
	if len(v.PendingToasts) > 0 {
		create.SetPendingToasts(v.PendingToasts)
	}
	// A call rejected as busy is born terminal (there is no transition to take), so a single Insert puts it in place.
	if v.EndReason != "" {
		create.SetEndReason(string(v.EndReason))
	}
	if v.EndedAt != 0 {
		create.SetEndedAt(v.EndedAt)
	}
	_, err := create.Save(ctx)
	return err
}

// ---------- state transitions (all conditional updates; 0 rows affected -> ok=false, so a latecomer automatically becomes a no-op) ----------

// versionAfter reads the current version of the row (the caller holds the row lock, so it is consistent within the same transaction).
func (repo *Call) versionAfter(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) (int64, error) {
	e, err := repo.client(tx).Query().Where(entcall.ID(callID)).Select(entcall.FieldStateVersion).Only(ctx)
	if err != nil {
		return 0, err
	}
	return e.StateVersion, nil
}

func (repo *Call) condResult(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, n int, err error) (int64, bool, error) {
	if err != nil {
		return 0, false, err
	}
	if n == 0 {
		return 0, false, nil
	}
	v, err := repo.versionAfter(ctx, tx, callID)
	return v, err == nil, err
}

// TakeCreationLease takes over the creation continuation: it succeeds only if the row is still CREATING, room_url has not been backfilled, and the lease has
// expired (or was never set). The conditional update ensures that only one concurrent resend takes over, so two requests
// never create the room at the provider at the same time.
func (repo *Call) TakeCreationLease(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, now, until time.Time) (bool, error) {
	n, err := repo.client(tx).Update().
		Where(
			entcall.ID(callID),
			entcall.StateEQ(string(call.StateCreating)),
			entcall.RoomURLIsNil(),
			entcall.Or(entcall.CreationLeaseUntilIsNil(), entcall.CreationLeaseUntilLTE(ms(now))),
		).
		SetCreationLeaseUntil(ms(until)).
		Save(ctx)
	return n > 0, err
}

// ReleaseCreationLease releases the lease voluntarily (when room creation fails), so the next resend can take over immediately instead of just waiting.
func (repo *Call) ReleaseCreationLease(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) error {
	_, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateEQ(string(call.StateCreating))).
		ClearCreationLeaseUntil().
		Save(ctx)
	return err
}

// PromoteCreatingDM: 1v1 CREATING -> CALLER_JOINING (backfill room_url, write the first-join deadline).
func (repo *Call) PromoteCreatingDM(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, roomURL string, firstJoinDDL, now time.Time) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateEQ(string(call.StateCreating))).
		SetState(string(call.StateCallerJoining)).
		SetRoomURL(roomURL).
		ClearCreatingDeadlineAt().
		ClearCreationLeaseUntil().
		SetFirstJoinDeadlineAt(ms(firstJoinDDL)).
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// BackfillGroupRoom: group CREATING backfills room_url and writes the first-join deadline (the state remains CREATING).
func (repo *Call) BackfillGroupRoom(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, roomURL string, firstJoinDDL, now time.Time) (int64, bool, error) {
	// The default deadline is written first (only if empty), then room_url is backfilled uniformly; two steps keep the
	// COALESCE(first_join_deadline_at, $new) semantics.
	if _, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateEQ(string(call.StateCreating)), entcall.FirstJoinDeadlineAtIsNil()).
		SetFirstJoinDeadlineAt(ms(firstJoinDDL)).
		Save(ctx); err != nil {
		return 0, false, err
	}
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateEQ(string(call.StateCreating))).
		SetRoomURL(roomURL).
		ClearCreatingDeadlineAt().
		ClearCreationLeaseUntil().
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// PromoteToRinging: CALLER_JOINING -> RINGING (webhook / joined-hint / the final judgement on deadline:
// the three channels converge on this conditional update, and whichever arrives first wins).
func (repo *Call) PromoteToRinging(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, ringDDL, now time.Time) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateEQ(string(call.StateCallerJoining))).
		SetState(string(call.StateRinging)).
		ClearFirstJoinDeadlineAt().
		SetRingDeadlineAt(ms(ringDDL)).
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// AcceptCAS: RINGING -> ANSWERED, only the first device succeeds (multi-device arbitration).
func (repo *Call) AcceptCAS(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, deviceID string, joinDDL, now time.Time) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateEQ(string(call.StateRinging))).
		SetState(string(call.StateAnswered)).
		SetAcceptedDeviceID(deviceID).
		ClearRingDeadlineAt().
		SetJoinDeadlineAt(ms(joinDDL)).
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// ReissueJoinWindow: re-fetch after crash recovery; when ANSWERED and this device is the answering device, the join window is reset.
func (repo *Call) ReissueJoinWindow(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, deviceID string, joinDDL, now time.Time) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID),
			entcall.StateEQ(string(call.StateAnswered)),
			entcall.AcceptedDeviceIDEQ(deviceID)).
		SetJoinDeadlineAt(ms(joinDDL)).
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// ReissueFirstJoinWindow: reuse after the caller collides with itself; resets the first-join window.
func (repo *Call) ReissueFirstJoinWindow(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, ddl, now time.Time) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID),
			entcall.StateIn(string(call.StateCreating), string(call.StateCallerJoining))).
		SetFirstJoinDeadlineAt(ms(ddl)).
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// Connect: ANSWERED -> CONNECTED, with connected_at taken as the later of the two parties' media join times.
func (repo *Call) Connect(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, connectedAtMS int64, now time.Time) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateEQ(string(call.StateAnswered))).
		SetState(string(call.StateConnected)).
		ClearJoinDeadlineAt().
		SetConnectedAt(connectedAtMS).
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// GroupActivate: CREATING/EMPTY_GRACE -> ACTIVE (first member joins / someone returns within the grace period).
func (repo *Call) GroupActivate(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, now time.Time) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID),
			entcall.StateIn(string(call.StateCreating), string(call.StateEmptyGrace))).
		SetState(string(call.StateActive)).
		ClearCreatingDeadlineAt().
		ClearFirstJoinDeadlineAt().
		ClearGraceDeadlineAt().
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// GroupToEmptyGrace: ACTIVE -> EMPTY_GRACE (the number of people in the room dropped to zero, 60s grace period).
func (repo *Call) GroupToEmptyGrace(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, graceDDL, now time.Time) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateEQ(string(call.StateActive))).
		SetState(string(call.StateEmptyGrace)).
		SetGraceDeadlineAt(ms(graceDDL)).
		AddStateVersion(1).
		SetStateChangedAt(ms(now)).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// Terminate: from -> to terminal transition (from is passed in by the caller holding the lock, so the condition is exactly one precondition state);
// clears all deadlines; an existing ended_at is not overwritten (COALESCE semantics).
func (repo *Call) Terminate(ctx *apicontext.ApiContext, tx *ent_call.Tx, v *call.Call, to call.State, reason call.EndReason, endedAtMS int64, now time.Time) (int64, bool, error) {
	upd := repo.client(tx).Update().
		Where(entcall.ID(v.CallID), entcall.StateEQ(string(v.State))).
		SetState(string(to)).
		SetEndReason(string(reason)).
		ClearCreatingDeadlineAt().
		ClearFirstJoinDeadlineAt().
		ClearRingDeadlineAt().
		ClearJoinDeadlineAt().
		ClearLeaveConfirmDeadlineAt().
		ClearGraceDeadlineAt().
		AddStateVersion(1).
		SetStateChangedAt(ms(now))
	if endedAtMS > 0 && v.EndedAt == 0 {
		upd.SetEndedAt(endedAtMS)
	}
	n, err := upd.Save(ctx)
	return repo.condResult(ctx, tx, v.CallID, n, err)
}

// BumpVersion increments the version (client-visible update without a state change: invitation changes, re-fetch after answering and so on).
func (repo *Call) BumpVersion(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) (int64, bool, error) {
	n, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.StateNotIn(
			string(call.StateRejected), string(call.StateCanceled),
			string(call.StateMissed), string(call.StateFailed), string(call.StateEnded))).
		AddStateVersion(1).
		Save(ctx)
	return repo.condResult(ctx, tx, callID, n, err)
}

// SetLeaveConfirm writes the session replacement confirmation deadline (an existing unexpired value is not postponed; not client-visible, so the version is not incremented).
func (repo *Call) SetLeaveConfirm(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, ddl time.Time) error {
	_, err := repo.client(tx).Update().
		Where(entcall.ID(callID),
			entcall.LeaveConfirmDeadlineAtIsNil(),
			entcall.StateIn(string(call.StateCallerJoining), string(call.StateRinging),
				string(call.StateAnswered), string(call.StateConnected))).
		SetLeaveConfirmDeadlineAt(ms(ddl)).
		Save(ctx)
	return err
}

func (repo *Call) ClearLeaveConfirm(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) error {
	_, err := repo.client(tx).Update().Where(entcall.ID(callID)).ClearLeaveConfirmDeadlineAt().Save(ctx)
	return err
}

// SetGroupNoJoinDeadline writes the overall "nobody joined" deadline of a group (activation time + ring duration).
// It reuses ring_deadline_at: group calls do not otherwise use this column, and the scan and the partial index already exist.
func (repo *Call) SetGroupNoJoinDeadline(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, ddl time.Time) error {
	_, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.CallTypeEQ(string(call.CallTypeGroup))).
		SetRingDeadlineAt(ms(ddl)).
		Save(ctx)
	return err
}

// ClearGroupNoJoinDeadline cancels the overall "nobody joined" timer of a group (a member other than the initiator joined the room).
func (repo *Call) ClearGroupNoJoinDeadline(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) error {
	_, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.CallTypeEQ(string(call.CallTypeGroup))).
		ClearRingDeadlineAt().
		Save(ctx)
	return err
}

// BackfillEndedAt backfills the media end time (end_ts of meeting.ended); it does not roll back the business terminal state and does not increment the version.
func (repo *Call) BackfillEndedAt(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, endedAtMS int64) error {
	_, err := repo.client(tx).Update().
		Where(entcall.ID(callID), entcall.EndedAtIsNil()).
		SetEndedAt(endedAtMS).
		Save(ctx)
	return err
}

// DeadlineOf returns the value of a deadline column on the row (0 = not set / not in the whitelist).
// The give-up decision of the scanner relies on it: when the final judgement on expiry fails the deadline keeps its original value and is not postponed any more.
func DeadlineOf(c *call.Call, column string) int64 {
	switch column {
	case entcall.FieldCreatingDeadlineAt:
		return c.CreatingDeadlineAt
	case entcall.FieldFirstJoinDeadlineAt:
		return c.FirstJoinDeadlineAt
	case entcall.FieldRingDeadlineAt:
		return c.RingDeadlineAt
	case entcall.FieldJoinDeadlineAt:
		return c.JoinDeadlineAt
	case entcall.FieldLeaveConfirmDeadlineAt:
		return c.LeaveConfirmDeadlineAt
	case entcall.FieldGraceDeadlineAt:
		return c.GraceDeadlineAt
	}
	return 0
}

var errBadColumn = errBadColumnT{}

type errBadColumnT struct{}

func (errBadColumnT) Error() string { return "repo: deadline column not in whitelist" }

// ---------- scan / snapshot (through the root client) ----------

func deadlinePredicate(column string, now time.Time) (func(*ent_call.CallQuery), error) {
	switch column {
	case entcall.FieldCreatingDeadlineAt:
		return func(q *ent_call.CallQuery) {
			q.Where(entcall.CreatingDeadlineAtNotNil(), entcall.CreatingDeadlineAtLTE(ms(now)))
		}, nil
	case entcall.FieldFirstJoinDeadlineAt:
		return func(q *ent_call.CallQuery) {
			q.Where(entcall.FirstJoinDeadlineAtNotNil(), entcall.FirstJoinDeadlineAtLTE(ms(now)))
		}, nil
	case entcall.FieldRingDeadlineAt:
		return func(q *ent_call.CallQuery) {
			q.Where(entcall.RingDeadlineAtNotNil(), entcall.RingDeadlineAtLTE(ms(now)))
		}, nil
	case entcall.FieldJoinDeadlineAt:
		return func(q *ent_call.CallQuery) {
			q.Where(entcall.JoinDeadlineAtNotNil(), entcall.JoinDeadlineAtLTE(ms(now)))
		}, nil
	case entcall.FieldLeaveConfirmDeadlineAt:
		return func(q *ent_call.CallQuery) {
			q.Where(entcall.LeaveConfirmDeadlineAtNotNil(), entcall.LeaveConfirmDeadlineAtLTE(ms(now)))
		}, nil
	case entcall.FieldGraceDeadlineAt:
		return func(q *ent_call.CallQuery) {
			q.Where(entcall.GraceDeadlineAtNotNil(), entcall.GraceDeadlineAtLTE(ms(now)))
		}, nil
	}
	return nil, errBadColumn
}

// ExpiredDue is a deadline that has expired (the call + the expiry time of that column).
type ExpiredDue struct {
	CallID     string
	DeadlineAt int64
}

// ListExpiredDue lists the calls whose deadline of a given kind has expired (the partial index keeps the scan set small), earliest expiry first.
//
// Ordered by expiry: the deadline of a call whose final judgement failed is not postponed, so it keeps appearing in the scan set until the give-up window
// (Timers.SnapshotGiveUp) runs out and a fallback terminal state is set; the earliest is processed and cleared first, so a backlog cannot
// crowd out newly expired calls forever.
func (repo *Call) ListExpiredDue(ctx *apicontext.ApiContext, column string, now time.Time, limit int) ([]ExpiredDue, error) {
	pred, err := deadlinePredicate(column, now)
	if err != nil {
		return nil, err
	}
	q := repo.db.Call.Query()
	pred(q)
	es, err := q.Order(ent_call.Asc(column)).Limit(limit).All(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]ExpiredDue, 0, len(es))
	for _, e := range es {
		c := fromEnt(e)
		out = append(out, ExpiredDue{CallID: c.CallID, DeadlineAt: DeadlineOf(c, column)})
	}
	return out, nil
}

// ListRoomExpired lists the calls whose room has expired but which are not yet terminal.
func (repo *Call) ListRoomExpired(ctx *apicontext.ApiContext, now time.Time, limit int) ([]string, error) {
	return repo.db.Call.Query().
		Where(entcall.RoomExpAtLTE(ms(now)), entcall.StateIn(activeStates...)).
		Limit(limit).IDs(ctx)
}

// ListActive lists all active calls (30s presence reconciliation).
func (repo *Call) ListActive(ctx *apicontext.ApiContext, limit int) ([]*call.Call, error) {
	es, err := repo.db.Call.Query().Where(entcall.StateIn(activeStates...)).Limit(limit).All(ctx)
	if err != nil {
		return nil, err
	}
	return fromEnts(es), nil
}

// ActiveCallsOf returns the sources of the active snapshot: 1v1 through a reverse lookup via the slots + the group calls of the groups the user belongs to.
func (repo *Call) ActiveCallsOf(ctx *apicontext.ApiContext, userPubkey string, groupIDs []string) ([]*call.Call, error) {
	slotIDs, err := repo.db.CallActiveSlot.Query().
		Where(callactiveslot.ID(userPubkey)).
		Select(callactiveslot.FieldCallID).Strings(ctx)
	if err != nil {
		return nil, err
	}
	preds := entcall.IDIn(slotIDs...)
	q := repo.db.Call.Query()
	if len(groupIDs) > 0 {
		q.Where(entcall.Or(
			preds,
			entcall.And(entcall.GroupIDIn(groupIDs...), entcall.StateIn(activeStates...)),
		))
	} else {
		q.Where(preds)
	}
	es, err := q.All(ctx)
	if err != nil {
		return nil, err
	}
	return fromEnts(es), nil
}

// AddPendingToasts merges pending busy notices (member -> inviter). The caller must already hold the call row lock.
func (repo *Call) AddPendingToasts(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string, add map[string]string) error {
	e, err := repo.client(tx).Get(ctx, callID)
	if err != nil {
		return notFound(err)
	}
	m := e.PendingToasts
	if m == nil {
		m = make(map[string]string, len(add))
	}
	maps.Copy(m, add)
	return repo.client(tx).UpdateOneID(callID).SetPendingToasts(m).Exec(ctx)
}

// TakePendingToasts locks the call row, takes the pending busy notices and clears them.
func (repo *Call) TakePendingToasts(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID string) (map[string]string, error) {
	e, err := repo.client(tx).Query().Where(entcall.ID(callID)).ForUpdate().Only(ctx)
	if err != nil {
		return nil, notFound(err)
	}
	if len(e.PendingToasts) == 0 {
		return nil, nil
	}
	return e.PendingToasts, repo.client(tx).UpdateOneID(callID).ClearPendingToasts().Exec(ctx)
}

// FillGroupName fills in the group name when it was not sent at call creation (it is optional) and a later /invite carries it. Only empty values are filled.
func (repo *Call) FillGroupName(ctx *apicontext.ApiContext, tx *ent_call.Tx, callID, name string) error {
	if name == "" {
		return nil
	}
	_, err := repo.client(tx).Update().
		Where(entcall.IDEQ(callID), entcall.GroupNameEQ("")).
		SetGroupName(name).Save(ctx)
	return err
}

// ---------- mapping ----------

// fromEnt maps an ent entity to the domain view; the right padding of CHAR(64) columns is trimmed uniformly.
func fromEnt(e *ent_call.Call) *call.Call {
	return &call.Call{
		CallID:                 e.ID,
		CallType:               call.CallType(e.CallType),
		ConversationID:         e.ConversationID,
		GroupID:                trimPad(deref(e.GroupID)),
		State:                  call.State(e.State),
		StateVersion:           e.StateVersion,
		CallerPubkey:           trimPad(e.CallerPubkey),
		CalleePubkey:           trimPad(deref(e.CalleePubkey)),
		CallerDeviceID:         deref(e.CallerDeviceID),
		AcceptedDeviceID:       deref(e.AcceptedDeviceID),
		CallerName:             e.CallerName,
		GroupName:              e.GroupName,
		PendingToasts:          e.PendingToasts,
		IsVideo:                e.IsVideo,
		RoomURL:                deref(e.RoomURL),
		RoomExpAt:              e.RoomExpAt,
		CreatingDeadlineAt:     deref(e.CreatingDeadlineAt),
		CreationLeaseUntil:     deref(e.CreationLeaseUntil),
		FirstJoinDeadlineAt:    deref(e.FirstJoinDeadlineAt),
		RingDeadlineAt:         deref(e.RingDeadlineAt),
		JoinDeadlineAt:         deref(e.JoinDeadlineAt),
		LeaveConfirmDeadlineAt: deref(e.LeaveConfirmDeadlineAt),
		GraceDeadlineAt:        deref(e.GraceDeadlineAt),
		ConnectedAt:            deref(e.ConnectedAt),
		EndedAt:                deref(e.EndedAt),
		EndReason:              call.EndReason(deref(e.EndReason)),
		StateChangedAt:         e.StateChangedAt,
	}
}

func fromEnts(es []*ent_call.Call) []*call.Call {
	out := make([]*call.Call, 0, len(es))
	for _, e := range es {
		out = append(out, fromEnt(e))
	}
	return out
}
