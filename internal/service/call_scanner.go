package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/ent_call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// RunScanner: the 5s deadline scan.
// All timeouts rely on persisted deadlines, instances contend through conditional updates, and a process restart loses nothing.
//
// Presence reconciliation (RunReconciler) is a **separate goroutine**: if the two shared one loop, one reconciliation round
// would have to query snapshots for up to 500 calls one by one (serially, 1-3 outbound calls each), and when the provider is slow the whole reconciliation round would hold up the deadline
// scan, so ringing timeouts and the final judgement on joining would all be late.
func (s *Service) RunScanner(ctx *apicontext.ApiContext) {
	ticker := time.NewTicker(s.timers.ScanEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// select picks at random when a tick and the cancellation are ready at the same time: no new round is started after shutdown.
			if ctx.Err() != nil {
				return
			}
			// A child trace is derived for each round: all logs of one scan round share one trace id,
			// so when investigating "why this round did not converge a certain call" the whole round can be pulled out.
			s.scanOnce(ctx.Trace())
		}
	}
}

// RunReconciler: a full presence reconciliation every 30s, which does not block the deadline scan.
// When a round runs longer than the period the ticker drops the backlogged ticks, so rounds never pile up.
func (s *Service) RunReconciler(ctx *apicontext.ApiContext) {
	ticker := time.NewTicker(s.timers.Reconcile)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			s.reconcileOnce(ctx.Trace())
		}
	}
}

const (
	scanBatch = 100
	// scanWorkers / reconcileWorkers: the limit of calls processed concurrently within a round. The processing of each call is independent of the others
	// (converging inside the transaction through row locks + conditional updates), and concurrency exists only so that one slow provider query does not hold up the other calls.
	// The limit also bounds the instantaneous concurrency towards the provider and the DB connection usage.
	scanWorkers      = 8
	reconcileWorkers = 8
)

// forEachBounded processes items with at most n in parallel and returns only after all are done (for the caller it is still "one round" semantics).
// After ctx is cancelled no new items are dispatched, and those already dispatched run to completion.
func forEachBounded[T any](ctx context.Context, n int, items []T, fn func(T)) {
	sem := make(chan struct{}, n)
	var wg sync.WaitGroup
	for _, it := range items {
		if ctx.Err() != nil {
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(it T) {
			defer wg.Done()
			defer func() { <-sem }()
			// A panic while handling one call is logged with its stack and does not end the process or the round.
			log.Protect(nil, "[Scanner] worker", func() { fn(it) })
		}(it)
	}
	wg.Wait()
}

// scanListStreak / reconcileListStreak track rounds whose database reads failed: WARN at first, ERROR once the
// failure persists (at most one per minute), INFO on recovery.
var (
	scanListStreak      = log.NewFailStreak(5)
	reconcileListStreak = log.NewFailStreak(3)
	// reconcileReadLog aggregates the per-call read failures of a reconciliation round (one WARN per minute).
	reconcileReadLog = log.NewLimiter(time.Minute)
	// anomalyOnce reports a snapshot anomaly once per call per hour instead of every reconciliation round.
	anomalyOnce = log.NewKeyedLimiter(time.Hour)
)

func (s *Service) scanOnce(ctx *apicontext.ApiContext) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId())
	now := s.now()
	s.sweepSnapFailures(now)
	// The list reads of one round fail together when the database is down: one line per round (failedLists).
	var failedLists []string
	var firstListErr error
	listFailed := func(what string, err error) {
		failedLists = append(failedLists, what)
		if firstListErr == nil {
			firstListErr = err
		}
	}
	scan := func(column string, handle func(*apicontext.ApiContext, string)) {
		due, err := s.CallRepo.ListExpiredDue(ctx, column, now, scanBatch)
		if err != nil {
			listFailed(column, err)
			return
		}
		forEachBounded(ctx, scanWorkers, due, func(d repo.ExpiredDue) {
			start := s.now()
			handle(ctx, d.CallID)
			// expiry -> the lag until this round processes it (including the scan period and queueing), and the processing time (including provider queries).
			// The processing result is seen in the [Timing] transition line of the same trace; without that line this round did not advance it (retry / already taken by another path).
			log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
				WithFields(log.String("callId", d.CallID)).
				Infof("[Timing] deadline handled column=%s dueLagMs=%d handleMs=%d",
					column, start.UnixMilli()-d.DeadlineAt, s.now().Sub(start).Milliseconds())
		})
	}
	scan("creating_deadline_at", s.expireCreating)
	scan("first_join_deadline_at", s.expireFirstJoin)
	scan("ring_deadline_at", s.expireRing)
	scan("join_deadline_at", s.expireJoin)
	scan("leave_confirm_deadline_at", s.expireLeaveConfirm)
	scan("grace_deadline_at", s.expireGrace)

	// Group invitation expiry is not in the deadline columns of calls (it is one row per member in call_invites),
	// and takes a separate pass: only call ids are fetched, and the concrete rows are deleted by expireInvites inside the transaction with the same time condition.
	if ids, err := s.InviteRepo.ListCallsWithExpired(ctx, now, scanBatch); err == nil {
		forEachBounded(ctx, scanWorkers, ids, func(id string) { s.expireInvites(ctx, id) })
	} else {
		listFailed("expired_invites", err)
	}

	if ids, err := s.CallRepo.ListRoomExpired(ctx, now, scanBatch); err == nil {
		forEachBounded(ctx, scanWorkers, ids, func(id string) { s.expireRoom(ctx, id) })
	} else {
		listFailed("room_expired", err)
	}

	if len(failedLists) > 0 {
		scanListStreak.Failf(logger, "[Scanner] scan list failed lists=%v: %s", failedLists, log.SafeErr(firstListErr))
		return
	}
	scanListStreak.OK(logger, "[Scanner] scan lists")
}

// beginExpireTx is the transaction boilerplate of the scan-type final judgements (a failed begin is only logged and the next scan round retries).
func (s *Service) beginExpireTx(ctx *apicontext.ApiContext, what, callID string) *ent_call.Tx {
	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", callID)).
			Warnf("[Scanner] %s begin tx failed: %s", what, log.SafeErr(err))
		return nil
	}
	return tx
}

func (s *Service) commitExpireTx(ctx *apicontext.ApiContext, tx *ent_call.Tx, what, callID string, p *pending) {
	if err := tx.Commit(); err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", callID)).
			Warnf("[Scanner] %s commit failed: %s", what, log.SafeErr(err))
		return
	}
	s.flush(ctx, p)
}

// snapshotOrGiveUp: the expiry of join / leave / empty-room deadlines only triggers the presence final judgement (only a fresh snapshot
// can advance the terminal state). A failed query is handed to providerFailed: the state and the **original deadline** are kept, the next scan round retries,
// and when the give-up window is exceeded a fallback terminal state is set.
func (s *Service) snapshotOrGiveUp(ctx *apicontext.ApiContext, callID, column string) (mediaprovider.Presence, bool) {
	snap, err := s.provider.Snapshot(ctx, mediaprovider.RoomRef{Name: callID})
	if err != nil {
		s.providerFailed(ctx, callID, column, "snapshot", err)
		return mediaprovider.Presence{}, false
	}
	s.clearSnapFailure(callID, column)
	return snap, true
}

// snapFailure is the consecutive query failure of one column of one call on this instance (retry count and first failure time, used for logs only).
type snapFailure struct {
	attempts int
	first    time.Time
}

// snapFailureTTL: records whose first failure is older than it are always cleared. The give-up window (default 60s) is far shorter than it, so what is still left
// can only be leftovers that were converged by another instance / already terminal and that this instance had no chance to delete.
const snapFailureTTL = 10 * time.Minute

func snapFailureKey(callID, column string) string { return callID + "|" + column }

func (s *Service) noteSnapFailure(callID, column string, now time.Time) snapFailure {
	s.snapFailMu.Lock()
	defer s.snapFailMu.Unlock()
	k := snapFailureKey(callID, column)
	f := s.snapFails[k]
	if f.attempts == 0 {
		f.first = now
	}
	f.attempts++
	s.snapFails[k] = f
	return f
}

func (s *Service) clearSnapFailure(callID, column string) {
	s.snapFailMu.Lock()
	defer s.snapFailMu.Unlock()
	delete(s.snapFails, snapFailureKey(callID, column))
}

func (s *Service) sweepSnapFailures(now time.Time) {
	s.snapFailMu.Lock()
	defer s.snapFailMu.Unlock()
	for k, f := range s.snapFails {
		if now.Sub(f.first) > snapFailureTTL {
			delete(s.snapFails, k)
		}
	}
}

// providerFailed handles a failed provider query during the final judgement on expiry (the snapshot / the lookup of room creation convergence).
//
// Pushing the deadline back by 2s as a backoff on every failure would never reach the end during a persistent provider outage: the call
// would stay in a non-terminal state, the active slots would not be released, and neither side could call. The push-back is also a database write:
// with multiple instances a query failure on **one instance** (for example its own outbound network being broken) would push the deadline away
// and the instances whose queries work would not see it in this round.
//
// So the deadline keeps its original value: any instance retries in its next scan round, and whoever succeeds makes the normal final judgement. The give-up window
// is counted from the persisted original deadline (naturally consistent across instances, independent of this instance's in-memory records): if the query still
// fails beyond Timers.SnapshotGiveUp, the call falls back to the terminal state provider_unavailable (room deletion + notification as usual).
func (s *Service) providerFailed(ctx *apicontext.ApiContext, callID, column, op string, cause error) {
	now := s.now()
	f := s.noteSnapFailure(callID, column, now)
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", callID))
	pre, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		s.warnExpire(ctx, "providerFailed", callID, err)
		return
	}
	ddl := repo.DeadlineOf(pre, column)
	if ddl == 0 || pre.State.Terminal() {
		s.clearSnapFailure(callID, column)
		return // already converged by another path
	}
	overdue := now.UnixMilli() - ddl
	if overdue < s.timers.SnapshotGiveUp.Milliseconds() {
		logger.Warnf("[Scanner] provider %s failed, keep deadline and retry next scan column=%s attempt=%d firstFailAt=%d overdueMs=%d giveUpMs=%d: %s",
			op, column, f.attempts, f.first.UnixMilli(), overdue, s.timers.SnapshotGiveUp.Milliseconds(), log.SafeErr(cause))
		return
	}
	// error level: a persistent provider outage that reaches the point of ending the call as a fallback is an incident for a human to look at, not operational noise.
	logger.Errorf("[Scanner] provider %s failing past give-up window, finalize provider_unavailable column=%s state=%s attempts=%d firstFailAt=%d overdueMs=%d: %s",
		op, column, pre.State, f.attempts, f.first.UnixMilli(), overdue, log.SafeErr(cause))
	s.finalizeProviderUnavailable(ctx, pre, column, ddl)
	s.clearSnapFailure(callID, column)
}

// finalizeProviderUnavailable: the provider queries of the final judgement on expiry keep failing -> fallback terminal state provider_unavailable.
// A connected call (CONNECTED / ACTIVE / EMPTY_GRACE) is recorded as ENDED and the others as FAILED (same basis as roomVanished).
// The deadline is re-checked inside the transaction to be unchanged: if another instance succeeded in the meantime and advanced the call, nothing is done here.
func (s *Service) finalizeProviderUnavailable(ctx *apicontext.ApiContext, pre *call.Call, column string, ddl int64) {
	var members []string
	if pre.CallType == call.CallTypeGroup {
		members, _ = s.conv.GroupMembers(ctx, pre.GroupID)
	}
	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "finalizeProviderUnavailable", pre.CallID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, pre.CallID)
	if err != nil || c.State.Terminal() || repo.DeadlineOf(c, column) != ddl {
		s.warnExpire(ctx, "finalizeProviderUnavailable", pre.CallID, err)
		return
	}
	to := call.StateFailed
	if c.State == call.StateConnected || c.State == call.StateActive || c.State == call.StateEmptyGrace {
		to = call.StateEnded
	}
	t := termination{to: to, reason: call.ReasonProviderUnavailable, source: call.SourceDeadline}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		s.warnExpire(ctx, "finalizeProviderUnavailable", pre.CallID, err)
		return
	}
	// terminate deletes the room only for calls with a room_url. When giving up during CREATING the row has no URL, but the room may already have been
	// created at the provider (a lost room-creation response is exactly the premise under which LookupRoom is called): a room deletion task is added by room name,
	// otherwise nobody would clean up that room. Deleting a room that does not exist is treated as success.
	if c.RoomURL == "" {
		if err := s.RoomDeleteRepo.Enqueue(ctx, tx, c.CallID, c.CallID, now); err != nil {
			s.warnExpire(ctx, "finalizeProviderUnavailable", pre.CallID, err)
			return
		}
	}
	switch {
	case c.CallType == call.CallTypeOneToOne && (c.State == call.StateCreating || c.State == call.StateCallerJoining):
		// The callee never rang, so only the caller is notified (the same basis as expireCreating / expireFirstJoin).
		p.add([]string{c.CallerPubkey}, "", evEnd(c, to, ver, now.UnixMilli(), snapView{}))
	case c.CallType == call.CallTypeOneToOne:
		addDMEnd(&p, c, to, ver, now.UnixMilli(), "")
	case c.State != call.StateCreating:
		// A group call that dies during CREATING sends no notification (the same basis as the group branch of expireFirstJoin); after activation the whole group receives call.end.
		p.add(members, "", evEnd(c, to, ver, now.UnixMilli(), snapView{}))
		s.addGroupMissed(ctx, tx, &p, c, to, ver, now)
	}
	s.commitExpireTx(ctx, tx, "finalizeProviderUnavailable", pre.CallID, &p)
}

// expireCreating: creation convergence timeout: first look up the room and keep converging, and only FAILED when the failure is confirmed.
func (s *Service) expireCreating(ctx *apicontext.ApiContext, callID string) {
	snap, ok := s.snapshotOrGiveUp(ctx, callID, "creating_deadline_at")
	if !ok {
		return
	}
	// The room exists but the row has no room_url (the room-creation response was lost / crash after room creation): ask the provider once.
	// Outside the transaction: no outbound call is made while holding the lock. If it cannot be found this round is skipped and the next round of the deadline converges:
	// "cannot read the URL" is not "room creation failed" and FAILED must not be decided from it, but it must not be retried forever either:
	// it shares the give-up window with snapshot failures, and when it runs out provider_unavailable is recorded.
	var roomURL string
	if snap.RoomExists {
		room, err := s.provider.LookupRoom(ctx, callID)
		if err != nil {
			s.providerFailed(ctx, callID, "creating_deadline_at", "lookup", err)
			return
		}
		roomURL = room.URL
	}
	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "expireCreating", callID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil || c.State != call.StateCreating || c.CreatingDeadlineAt == 0 || c.CreatingDeadlineAt > now.UnixMilli() {
		s.warnExpire(ctx, "expireCreating", callID, err)
		return
	}
	if snap.RoomExists {
		if c.CallType == call.CallTypeOneToOne {
			ver, ok, err := s.CallRepo.PromoteCreatingDM(ctx, tx, callID, roomURL, now.Add(s.timers.FirstJoin), now)
			if err != nil || !ok {
				s.warnExpire(ctx, "expireCreating", callID, err)
				return
			}
			if err := s.insertTransition(ctx, tx, callID, ver, c.State, call.StateCallerJoining,
				"room_ready", call.SourceDeadline, "", "", "", now); err != nil {
				s.warnExpire(ctx, "expireCreating", callID, err)
				return
			}
		} else {
			ver, ok, err := s.CallRepo.BackfillGroupRoom(ctx, tx, callID, roomURL, now.Add(s.timers.FirstJoin), now)
			if err != nil || !ok {
				s.warnExpire(ctx, "expireCreating", callID, err)
				return
			}
			if err := s.insertTransition(ctx, tx, callID, ver, c.State, c.State,
				"room_ready", call.SourceDeadline, "", "", "", now); err != nil {
				s.warnExpire(ctx, "expireCreating", callID, err)
				return
			}
		}
	} else {
		// The room is confirmed not to exist -> room creation failed.
		t := termination{to: call.StateFailed, reason: call.ReasonCreateFailed, source: call.SourceDeadline}
		ver, ok, err := s.terminate(ctx, tx, c, t, now)
		if err != nil || !ok {
			s.warnExpire(ctx, "expireCreating", callID, err)
			return
		}
		if c.CallType == call.CallTypeOneToOne {
			p.add([]string{c.CallerPubkey}, "", evEnd(c, call.StateFailed, ver, now.UnixMilli(), snapView{}))
		}
	}
	s.commitExpireTx(ctx, tx, "expireCreating", callID, &p)
}

// warnExpire logs only on real errors (a silent skip because a condition is not met passes nil).
func (s *Service) warnExpire(ctx *apicontext.ApiContext, what, callID string, err error) {
	if err != nil && !errors.Is(err, repo.ErrNotFound) {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", callID)).
			Warnf("[Scanner] %s failed: %s", what, log.SafeErr(err))
	}
}

// expireFirstJoin: final judgement on the first join: if the caller is in the room the positive transition is made up, and only when not in the room is it FAILED.
func (s *Service) expireFirstJoin(ctx *apicontext.ApiContext, callID string) {
	snap, ok := s.snapshotOrGiveUp(ctx, callID, "first_join_deadline_at")
	if !ok {
		return
	}
	pre, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		return
	}
	var seen []seenInRoom
	if pre.CallType == call.CallTypeGroup && snap.RoomExists {
		seen = s.legitSessions(ctx, pre.GroupID, snap)
	}
	legitMember := len(seen) > 0

	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "expireFirstJoin", callID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil || c.FirstJoinDeadlineAt == 0 || c.FirstJoinDeadlineAt > now.UnixMilli() {
		s.warnExpire(ctx, "expireFirstJoin", callID, err)
		return
	}
	switch {
	case c.CallType == call.CallTypeOneToOne && c.State == call.StateCallerJoining:
		if snap.RoomExists && snap.Has(c.CallerPubkey) {
			ringDDL := now.Add(s.timers.Ring)
			ver, ok, err := s.CallRepo.PromoteToRinging(ctx, tx, callID, ringDDL, now)
			if err != nil || !ok {
				s.warnExpire(ctx, "expireFirstJoin", callID, err)
				return
			}
			if err := s.insertTransition(ctx, tx, callID, ver, c.State, call.StateRinging,
				"caller_in_room", call.SourceDeadline, "", "", "", now); err != nil {
				s.warnExpire(ctx, "expireFirstJoin", callID, err)
				return
			}
			c.State, c.StateVersion, c.RingDeadlineAt = call.StateRinging, ver, ringDDL.UnixMilli()
			p.add([]string{c.CalleePubkey}, "", evIncoming(c, call.StateRinging, ver, now.UnixMilli(), snapView{}))
			break
		}
		reason := call.ReasonFirstJoinTimeout
		if !snap.RoomExists {
			reason = call.ReasonRoomUnavailable
		}
		t := termination{to: call.StateFailed, reason: reason, source: call.SourceDeadline}
		ver, ok, err := s.terminate(ctx, tx, c, t, now)
		if err != nil || !ok {
			s.warnExpire(ctx, "expireFirstJoin", callID, err)
			return
		}
		// Failure notice for the caller; the callee never rang and is not notified.
		p.add([]string{c.CallerPubkey}, "", evEnd(c, call.StateFailed, ver, now.UnixMilli(), snapView{}))

	case c.CallType == call.CallTypeGroup && c.State == call.StateCreating:
		if legitMember {
			// The same basis as the hint path: first record the people in the room in the snapshot, so that the members[] of the activation frame is complete.
			if err := s.recordSnapshotJoined(ctx, tx, callID, seen, now); err != nil {
				s.warnExpire(ctx, "expireFirstJoin", callID, err)
				return
			}
			if err := s.activateGroup(ctx, tx, c, call.SourceDeadline, &p); err != nil {
				s.warnExpire(ctx, "expireFirstJoin", callID, err)
				return
			}
			break
		}
		reason := call.ReasonFirstJoinTimeout
		if !snap.RoomExists {
			reason = call.ReasonRoomUnavailable
		}
		t := termination{to: call.StateFailed, reason: reason, source: call.SourceDeadline}
		if _, _, err := s.terminate(ctx, tx, c, t, now); err != nil {
			s.warnExpire(ctx, "expireFirstJoin", callID, err)
			return
		}

	default:
		return
	}
	s.commitExpireTx(ctx, tx, "expireFirstJoin", callID, &p)
}

// expireInvites: group invitation expiry: clear the expired invitation rows, refresh the list, and immediately advance the empty-room decision.
//
// **No stop-ringing event is sent**: stopping the ringing of invitees is still done by the client with a local timer based on inviteDeadlineAt.
// People who did not answer receive an extra missed-call notice (Push-003, not a WS event). This server pass
// is responsible only for two things the client cannot do:
//  1. People who timed out disappear from the ringing in members[], and the banner of the whole group has to change accordingly (before, it was updated only on the next
//     member change, so when everyone timed out it stayed on the first frame until the call ended);
//  2. When the last invitation expires the call meets the empty-room definition and enters the 60s grace period at once, without waiting for the presence reconciliation
//     round every 30s (the worst-case convergence shrinks from 135s to 110s).
//
// **Deleting the rows is the terminating condition**: members[] is already filtered by time, so not deleting would also be correct; the deletion makes this batch of
// invitations disappear from the next scan round, otherwise they would be picked up every 5s and the banner resent every 5s.
func (s *Service) expireInvites(ctx *apicontext.ApiContext, callID string) {
	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "expireInvites", callID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil {
		s.warnExpire(ctx, "expireInvites", callID, err)
		return
	}
	missed, err := s.InviteRepo.ExpiredRinging(ctx, tx, callID, now)
	if err != nil {
		s.warnExpire(ctx, "expireInvites", callID, err)
		return
	}
	n, err := s.InviteRepo.DeleteExpired(ctx, tx, callID, now)
	if err != nil {
		s.warnExpire(ctx, "expireInvites", callID, err)
		return
	}
	// n==0: the invitation was already cleared by /join, or was legitimately invited again and renewed between the scan and this transaction.
	// Already terminal / already in the grace period: just clear the rows and send no event.
	if n == 0 || c.CallType != call.CallTypeGroup || c.State != call.StateActive {
		s.commitExpireTx(ctx, tx, "expireInvites", callID, &p)
		return
	}
	// Decide the empty room first and then refresh the banner: the state in the banner payload must honestly reflect "already in the grace period" and carry graceDeadlineAt;
	// the other way round, a list with state=ACTIVE would be broadcast first and only the next beat would reveal that it is already in the grace period.
	if err := s.enterEmptyGraceIfDue(ctx, tx, c, call.SourceDeadline, "", "", "", now); err != nil {
		s.warnExpire(ctx, "expireInvites", callID, err)
		return
	}
	if err := s.refreshGroupBanner(ctx, tx, c, "invite_timeout",
		call.SourceDeadline, "", "", "", now, &p); err != nil {
		s.warnExpire(ctx, "expireInvites", callID, err)
		return
	}
	// People whose ringing timed out and who never answered get a missed-call notice (Push-003); a timeout of someone who accepted but did not join the room does not count as missed.
	// It comes after the banner refresh, so the snapshot carries the final state and version of this round.
	members, err := s.groupMembers(ctx, tx, c, now.UnixMilli())
	if err != nil {
		s.warnExpire(ctx, "expireInvites", callID, err)
		return
	}
	p.add(missed, "", evMissed(c, c.State, c.StateVersion, now.UnixMilli(), snapView{members: members}))
	log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", callID)).
		Infof("[Scanner] group invites expired cleared=%d state=%s", n, c.State)
	s.commitExpireTx(ctx, tx, "expireInvites", callID, &p)
}

// expireRing: nobody answered in 45s -> MISSED (does not depend on presence).
// When every device of the callee reported "not alerted" (calleeNotAlerted; only reports the callee client judged to come from a friend are recorded)
// and the hint quota of this caller -> callee pair is still available (takeNotAlertedHint), the caller's call.end also carries data.calleeNotAlerted=true.
func (s *Service) expireRing(ctx *apicontext.ApiContext, callID string) {
	// Decided outside the transaction first: the device directory makes an HTTP call, which must not wait while the row lock is held.
	notAlerted := s.calleeNotAlerted(ctx, callID)
	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "expireRing", callID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil || c.RingDeadlineAt == 0 || c.RingDeadlineAt > now.UnixMilli() {
		s.warnExpire(ctx, "expireRing", callID, err)
		return
	}
	// For a group call this column is the overall "nobody joined" deadline, see expireGroupNoJoin.
	if c.CallType == call.CallTypeGroup {
		if err := s.expireGroupNoJoin(ctx, tx, c, now, &p); err != nil {
			s.warnExpire(ctx, "expireGroupNoJoin", callID, err)
			return
		}
		s.commitExpireTx(ctx, tx, "expireGroupNoJoin", callID, &p)
		return
	}
	if c.State != call.StateRinging {
		return
	}
	t := termination{to: call.StateMissed, reason: call.ReasonTimeout, source: call.SourceDeadline}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		s.warnExpire(ctx, "expireRing", callID, err)
		return
	}
	// The quota is taken only after the terminal transition succeeded and the callee was judged not alerted on every device; a plain timeout /
	// no report takes none. When rate-limited the delivery is the same as a plain timeout.
	callerMark := notAlerted && s.takeNotAlertedHint(ctx, c)
	addDMEndCallerMark(&p, c, call.StateMissed, ver, now.UnixMilli(), "", callerMark)
	s.commitExpireTx(ctx, tx, "expireRing", callID, &p)
}

// expireGroupNoJoin: the overall group "nobody joined" timer expired. Within Ring (45s) from activation
// nobody other than the initiator has been in the room -> the whole call ENDED (timeout): EV-002 to the whole group stops ringing and removes the banner, and invitees still ringing
// get a missed-call notice and the incoming-call push is cancelled; the initiator side shows "the call timed out, please try again" accordingly.
// An additional invitation does not reset the timer, and the ringing deadline of invitations made during the call is capped at the same moment (InviteCallMembers), so all invitations expire together.
func (s *Service) expireGroupNoJoin(ctx *apicontext.ApiContext, tx *ent_call.Tx, c *call.Call, now time.Time, p *pending) error {
	if c.State != call.StateActive && c.State != call.StateEmptyGrace {
		return nil
	}
	spans, err := s.SessionRepo.SessionsOf(ctx, tx, c.CallID)
	if err != nil {
		return err
	}
	for _, sp := range spans {
		if sp.User != c.CallerPubkey && sp.JoinedAt != 0 {
			// Someone has been in the room (the timer should already have been cancelled when they joined): clear the timer and go by the empty-room rules.
			return s.CallRepo.ClearGroupNoJoinDeadline(ctx, tx, c.CallID)
		}
	}
	// Invitees who expire at the same moment as this expiry and never answered (their invitation rows are silently cleared in the terminal state by the following expireInvites).
	ringing, err := s.InviteRepo.ExpiredRinging(ctx, tx, c.CallID, now)
	if err != nil {
		return err
	}
	t := termination{to: call.StateEnded, reason: call.ReasonTimeout, source: call.SourceDeadline}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		return err
	}
	members, err := s.conv.GroupMembers(ctx, c.GroupID)
	if err != nil {
		members = nil // if the roster cannot be obtained the initiator is still notified, and the terminal state is not blocked.
	}
	callerEnd := evEnd(c, call.StateEnded, ver, now.UnixMilli(), snapView{})
	callerEnd.EndReasonKey = endReasonTimeoutRetryKey
	p.add([]string{c.CallerPubkey}, "", callerEnd)
	var others []string
	for _, member := range members {
		if member != c.CallerPubkey {
			others = append(others, member)
		}
	}
	p.add(others, "", evEnd(c, call.StateEnded, ver, now.UnixMilli(), snapView{}))
	p.add(ringing, "", evMissed(c, call.StateEnded, ver, now.UnixMilli(), snapView{}))
	addRingCancel(p, ringing, "", c, call.StateEnded, ver, now.UnixMilli(), snapView{})
	c.State, c.StateVersion, c.EndReason = call.StateEnded, ver, call.ReasonTimeout
	return nil
}

// expireJoin: final judgement on joining the room after accepting: if both parties are in the room CONNECTED is made up, otherwise FAILED.
func (s *Service) expireJoin(ctx *apicontext.ApiContext, callID string) {
	snap, ok := s.snapshotOrGiveUp(ctx, callID, "join_deadline_at")
	if !ok {
		return
	}
	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "expireJoin", callID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil || c.State != call.StateAnswered || c.JoinDeadlineAt == 0 || c.JoinDeadlineAt > now.UnixMilli() {
		s.warnExpire(ctx, "expireJoin", callID, err)
		return
	}
	if snap.RoomExists && snap.Has(c.CallerPubkey) && snap.Has(c.CalleePubkey) {
		var connectedAt int64
		for _, part := range snap.Participants {
			if (part.UserID == c.CallerPubkey || part.UserID == c.CalleePubkey) && part.JoinedAt.UnixMilli() > connectedAt {
				connectedAt = part.JoinedAt.UnixMilli()
			}
		}
		ver, ok, err := s.CallRepo.Connect(ctx, tx, callID, connectedAt, now)
		if err != nil || !ok {
			s.warnExpire(ctx, "expireJoin", callID, err)
			return
		}
		if err := s.insertTransition(ctx, tx, callID, ver, c.State, call.StateConnected,
			"both_in_room", call.SourceDeadline, "", "", "", now); err != nil {
			s.warnExpire(ctx, "expireJoin", callID, err)
			return
		}
	} else {
		reason := call.ReasonJoinTimeout
		if !snap.RoomExists {
			reason = call.ReasonRoomUnavailable
		}
		t := termination{to: call.StateFailed, reason: reason, source: call.SourceDeadline}
		ver, ok, err := s.terminate(ctx, tx, c, t, now)
		if err != nil || !ok {
			s.warnExpire(ctx, "expireJoin", callID, err)
			return
		}
		addDMEnd(&p, c, call.StateFailed, ver, now.UnixMilli(), "")
	}
	s.commitExpireTx(ctx, tx, "expireJoin", callID, &p)
}

// leaveConfirmTimerSlack: the in-process timer fires this much later than the deadline, absorbing millisecond-level jitter of clock readings,
// which guarantees that deadline <= now holds when it fires (otherwise expireLeaveConfirm would skip it as not yet expired).
const leaveConfirmTimerSlack = 100 * time.Millisecond

// armLeaveConfirmTimer: after the leave confirmation deadline is written (after the commit), set an expiry timer on this instance.
//
// It only changes "how fast an expiry is handled" and not the confirmation window itself: before, an expiry had to wait for the next 5s scan round, and the observed
// time from webhook to ENDED was about 6-9s (5s window + 0-5s scan wait + snapshot). When the timer fires it first reads the database: if the deadline has been
// cleared (the peer came back) or the call is already terminal, no outbound call is made; the final judgement still goes through expireLeaveConfirm (lock + conditional update),
// and when triggered concurrently with the scan or other instances only one side takes effect. On process exit / a lost timer the scan remains the fallback.
func (s *Service) armLeaveConfirmTimer(ctx *apicontext.ApiContext, callID string, p *pending) {
	if !s.preciseLeaveConfirm {
		return
	}
	d := s.timers.LeaveConfirm + leaveConfirmTimerSlack
	p.afterCommit(func() {
		bg := ctx.Detach()
		time.AfterFunc(d, func() {
			log.Protect(log.WithTraceIds(bg.GetTraceId(), bg.GetRootTraceId()).WithFields(log.String("callId", callID)),
				"[Scanner] leave confirm timer", func() { s.fireLeaveConfirm(bg, callID) })
		})
	})
}

// fireLeaveConfirm is the expiry callback of the in-process timer.
func (s *Service) fireLeaveConfirm(ctx *apicontext.ApiContext, callID string) {
	c, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil || c.State.Terminal() || c.LeaveConfirmDeadlineAt == 0 ||
		c.LeaveConfirmDeadlineAt > s.now().UnixMilli() {
		return
	}
	start := s.now()
	s.expireLeaveConfirm(ctx, callID)
	log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", callID)).
		Infof("[Timing] deadline handled column=leave_confirm_deadline_at via=timer dueLagMs=%d handleMs=%d",
			start.UnixMilli()-c.LeaveConfirmDeadlineAt, s.now().Sub(start).Milliseconds())
}

// expireLeaveConfirm: the session replacement confirmation expired: final judgement by the set of expected participants.
func (s *Service) expireLeaveConfirm(ctx *apicontext.ApiContext, callID string) {
	// trustDB: the database has already confirmed that someone left and did not return -> no snapshot is queried, and the in-room decision looks only at the database (see leftWithoutReturn).
	trustDB := s.leaveConfirmTrustDB && s.leftWithoutReturn(ctx, callID)
	var snap mediaprovider.Presence
	if trustDB {
		snap = mediaprovider.Presence{RoomExists: true}
	} else {
		var ok bool
		if snap, ok = s.snapshotOrGiveUp(ctx, callID, "leave_confirm_deadline_at"); !ok {
			return
		}
	}
	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "expireLeaveConfirm", callID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil || c.State.Terminal() || c.LeaveConfirmDeadlineAt == 0 || c.LeaveConfirmDeadlineAt > now.UnixMilli() {
		s.warnExpire(ctx, "expireLeaveConfirm", callID, err)
		return
	}
	joined, err := s.SessionRepo.JoinedUsers(ctx, tx, callID)
	if err != nil {
		s.warnExpire(ctx, "expireLeaveConfirm", callID, err)
		return
	}
	// The in-room decision follows the same evidence rule as reconcile: the absence in a snapshot cannot override a recent joined of the webhook
	// (presence is eventually consistent, see the comment of reconcileOnce). The session of the person who left is already LEFT,
	// and is not saved by this grace period: the grace period protects only the party who "is still in the room but whom the snapshot has not caught up with".
	present := func(user string) bool {
		if trustDB {
			// When no snapshot is queried the database is the only evidence: JOINED means in the room, and the PresenceGrace age threshold is not applied: that threshold
			// is the rule of "whether the absence in a snapshot can override an old joined", and without a snapshot there is no absence to compare. Otherwise, if between the lock-free read and taking the lock
			// the person who left came back (joined persisted) while the other party had been in the room for over 90s, the call would be wrongly judged as not in the room and ended.
			_, ok := joined[user]
			return ok
		}
		if snap.RoomExists && snap.Has(user) {
			return true
		}
		at, ok := joined[user]
		return ok && now.UnixMilli()-at < s.timers.PresenceGrace.Milliseconds()
	}
	allPresent := false
	switch c.State {
	case call.StateCallerJoining, call.StateRinging:
		allPresent = present(c.CallerPubkey)
	case call.StateAnswered, call.StateConnected:
		allPresent = present(c.CallerPubkey) && present(c.CalleePubkey)
	}
	if allPresent {
		if err := s.CallRepo.ClearLeaveConfirm(ctx, tx, callID); err != nil {
			s.warnExpire(ctx, "expireLeaveConfirm", callID, err)
			return
		}
		s.commitExpireTx(ctx, tx, "expireLeaveConfirm", callID, &p)
		return
	}

	var t termination
	switch {
	case !snap.RoomExists && c.State == call.StateConnected:
		t = termination{to: call.StateEnded, reason: call.ReasonRoomUnavailable}
	case !snap.RoomExists:
		t = termination{to: call.StateFailed, reason: call.ReasonRoomUnavailable}
	case c.State == call.StateConnected:
		t = termination{to: call.StateEnded, reason: call.ReasonNetwork}
	case c.State == call.StateAnswered:
		t = termination{to: call.StateFailed, reason: call.ReasonJoinTimeout}
	default: // CALLER_JOINING / RINGING: the caller left abnormally
		t = termination{to: call.StateFailed, reason: call.ReasonCallerLeft}
	}
	t.source = call.SourceDeadline
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		s.warnExpire(ctx, "expireLeaveConfirm", callID, err)
		return
	}
	addDMEnd(&p, c, t.to, ver, now.UnixMilli(), "")
	s.commitExpireTx(ctx, tx, "expireLeaveConfirm", callID, &p)
}

// leftWithoutReturn: a lock-free pre-read before the leave confirmation expires: whether any expected participant **has a leave record** (some session
// has left_at) and currently has no JOINED session. When it holds, the only case in which a snapshot could change the conclusion is "they have in fact returned to the room but
// the joined webhook / hint has not yet been persisted"; LeaveConfirmTrustDB accepts this and saves the snapshot (about 0.7s on Stream).
// A participant who never joined the room (the callee in ANSWERED who has not come in yet) does not count: that is not evidence of leaving.
// If they return between the pre-read and taking the lock, JoinedUsers after taking the lock will see it and no wrongful hang-up occurs (present looks only at the database).
// Any read failure returns false (falling back to the original path of querying the snapshot).
func (s *Service) leftWithoutReturn(ctx *apicontext.ApiContext, callID string) bool {
	c, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil || c.CallType != call.CallTypeOneToOne || c.State.Terminal() {
		return false
	}
	var expected []string
	switch c.State {
	case call.StateCallerJoining, call.StateRinging:
		expected = []string{c.CallerPubkey}
	case call.StateAnswered, call.StateConnected:
		expected = []string{c.CallerPubkey, c.CalleePubkey}
	default:
		return false
	}
	joined, err := s.SessionRepo.JoinedUsers(ctx, nil, callID)
	if err != nil {
		return false
	}
	spans, err := s.SessionRepo.SessionsOf(ctx, nil, callID)
	if err != nil {
		return false
	}
	for _, u := range expected {
		if _, in := joined[u]; in {
			continue
		}
		for _, sp := range spans {
			if sp.User == u && sp.LeftAt > 0 {
				return true
			}
		}
	}
	return false
}

// expireGrace: the group empty-room grace period expired: ENDED only when a fresh snapshot confirms it is still empty.
func (s *Service) expireGrace(ctx *apicontext.ApiContext, callID string) {
	snap, ok := s.snapshotOrGiveUp(ctx, callID, "grace_deadline_at")
	if !ok {
		return
	}
	pre, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		return
	}
	// The revival threshold is the dual of the empty-room definition: only >= 2 legitimate members in the snapshot count as "the room is alive again";
	// one person alone does not lift the grace period: a valid invitation (queried inside the transaction) is the credential for extending life when alone.
	legitCount := 0
	if snap.RoomExists {
		legitCount = len(s.legitMembers(ctx, pre.GroupID, snap))
	}
	members, _ := s.conv.GroupMembers(ctx, pre.GroupID)

	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "expireGrace", callID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil || c.State != call.StateEmptyGrace || c.GraceDeadlineAt == 0 || c.GraceDeadlineAt > now.UnixMilli() {
		s.warnExpire(ctx, "expireGrace", callID, err)
		return
	}
	revive := legitCount >= 2
	if !revive {
		if invs, err := s.InviteRepo.ListValid(ctx, tx, c.CallID, now); err == nil && len(invs) > 0 {
			revive = true
		}
	}
	if revive {
		if err := s.activateGroup(ctx, tx, c, call.SourceDeadline, &p); err != nil {
			s.warnExpire(ctx, "expireGrace", callID, err)
			return
		}
		s.commitExpireTx(ctx, tx, "expireGrace", callID, &p)
		return
	}
	reason := call.ReasonEmptyTimeout
	if !snap.RoomExists {
		reason = call.ReasonRoomUnavailable
	}
	t := termination{to: call.StateEnded, reason: reason, source: call.SourceDeadline}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		s.warnExpire(ctx, "expireGrace", callID, err)
		return
	}
	p.add(members, "", evEnd(c, call.StateEnded, ver, now.UnixMilli(), snapView{}))
	s.commitExpireTx(ctx, tx, "expireGrace", callID, &p)
}

// expireRoom: the room expired (the product maximum call duration).
func (s *Service) expireRoom(ctx *apicontext.ApiContext, callID string) {
	pre, err := s.CallRepo.Get(ctx, nil, callID)
	if err != nil {
		return
	}
	var members []string
	if pre.CallType == call.CallTypeGroup {
		members, _ = s.conv.GroupMembers(ctx, pre.GroupID)
	}

	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "expireRoom", callID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, callID)
	if err != nil || c.State.Terminal() || c.RoomExpAt > now.UnixMilli() {
		s.warnExpire(ctx, "expireRoom", callID, err)
		return
	}
	var t termination
	switch c.State {
	case call.StateConnected, call.StateActive, call.StateEmptyGrace:
		t = termination{to: call.StateEnded, reason: call.ReasonRoomExpired}
	default:
		t = termination{to: call.StateFailed, reason: call.ReasonRoomUnavailable}
	}
	t.source = call.SourceDeadline
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		s.warnExpire(ctx, "expireRoom", callID, err)
		return
	}
	if c.CallType == call.CallTypeOneToOne {
		addDMEnd(&p, c, t.to, ver, now.UnixMilli(), "")
	} else {
		p.add(members, "", evEnd(c, t.to, ver, now.UnixMilli(), snapView{}))
		s.addGroupMissed(ctx, tx, &p, c, t.to, ver, now)
	}
	s.commitExpireTx(ctx, tx, "expireRoom", callID, &p)
}

// reconcileOnce: a full presence reconciliation every 30s:
// the room does not exist (404) -> fallback terminal state; member drift -> synthesize a left fact and reuse the same convergence logic.
//
// ⚠️ The evidence strength is asymmetric: the joined of the webhook is a definite fact pushed actively by the provider,
// while the presence REST is an eventually consistent snapshot with delays of up to 15s, and its identity fields can be
// truncated by the provider (see IdentityMatches), so the "absence" of an equality comparison is a permanent illusion.
// Presence is judged with the session id as exact evidence and the identity prefix as tolerance; for an absence to count as evidence of leaving both must hold:
//  1. the join is older than PresenceGrace (the propagation delay of the snapshot can no longer explain the absence);
//  2. the snapshot has no participant that cannot be attributed (failing to attribute means the snapshot and the identity system do not match, and the whole snapshot is untrusted).
//
// Failure mode: without this threshold, every call that has just connected would be judged "everyone left" by a snapshot that has not yet synchronized at the first reconciliation tick after
// connecting and be killed by mistake: the users are still in the room, and it is the room deletion that kicks them out.
func (s *Service) reconcileOnce(ctx *apicontext.ApiContext) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId())
	start := s.now()
	calls, err := s.CallRepo.ListActive(ctx, 500)
	if err != nil {
		reconcileListStreak.Failf(logger, "[Scanner] reconcile list failed: %s", log.SafeErr(err))
		return
	}
	reconcileListStreak.OK(logger, "[Scanner] reconcile list")
	// The calls are independent of each other and run with bounded concurrency: the duration of a round drops from "number of calls x snapshot latency" to about 1/reconcileWorkers of it.
	forEachBounded(ctx, reconcileWorkers, calls, func(c *call.Call) { s.reconcileCall(ctx, c, logger) })
	elapsed := s.now().Sub(start)
	// Every 30 s per instance: DEBUG, INFO only for a slow round (a third of the period) with calls.
	line := logger.Debugf
	if len(calls) > 0 && elapsed > slowReconcileRound {
		line = logger.Infof
	}
	line("[Timing] reconcile round calls=%d elapsedMs=%d", len(calls), elapsed.Milliseconds())
}

// slowReconcileRound: a reconciliation round slower than this is logged at INFO.
const slowReconcileRound = 10 * time.Second

// reconcileReadFailed logs a failed read of one call during reconciliation (the call is skipped this round and retried
// in the next one): aggregated, one WARN per minute.
func reconcileReadFailed(logger *log.ContextLogger, what, callID string, err error) {
	if errors.Is(err, repo.ErrNotFound) {
		return
	}
	reconcileReadLog.Warnf(logger.WithFields(log.String("callId", callID)), "[Scanner] reconcile %s failed, call skipped this round: %s", what, log.SafeErr(err))
}

// reconcileCall does one presence reconciliation for one active call (the single-call body of reconcileOnce, callable concurrently).
func (s *Service) reconcileCall(ctx *apicontext.ApiContext, c *call.Call, logger *log.ContextLogger) {
	if c.RoomURL == "" {
		return // the room has not been created yet, which is handled by creation convergence
	}
	snap, err := s.provider.Snapshot(ctx, mediaprovider.RoomRef{Name: c.CallID})
	if err != nil {
		reconcileReadFailed(logger, "snapshot", c.CallID, err)
		return // a failed query never triggers a correction
	}
	if !snap.RoomExists {
		s.roomVanished(ctx, c)
		return
	}
	joined, err := s.SessionRepo.JoinedUsers(ctx, nil, c.CallID)
	if err != nil {
		reconcileReadFailed(logger, "joined users read", c.CallID, err)
		return
	}
	knownSess, err := s.SessionRepo.SessionIDsOf(ctx, nil, c.CallID)
	if err != nil {
		reconcileReadFailed(logger, "session ids read", c.CallID, err)
		return
	}
	if reason := snapshotAnomaly(c, snap, knownSess); reason != "" {
		// The snapshot does not match the identity system -> the absence it reports is likewise untrusted, and the whole call is skipped.
		// error level: this is a mapping / configuration problem for a human to investigate, not operational noise;
		// once per call per hour (the anomaly repeats every round while it lasts), the repeats at DEBUG.
		if anomalyOnce.Allow(c.CallID) {
			logger.Errorf("[Scanner] reconcile snapshot anomaly, absence not trusted callId=%s: %s", c.CallID, reason)
		} else {
			logger.Debugf("[Scanner] reconcile snapshot anomaly (repeat) callId=%s: %s", c.CallID, reason)
		}
		return
	}
	now := s.now().UnixMilli()
	for user, joinedAt := range joined {
		if snap.Has(user) {
			continue // present by identity (including a hit by truncated prefix)
		}
		sess, err := s.SessionRepo.JoinedSessionOf(ctx, nil, c.CallID, user)
		if err != nil {
			reconcileReadFailed(logger, "joined session read", c.CallID, err)
			continue
		}
		if sess == "" {
			continue
		}
		if snap.HasSession(mediaprovider.SessionID(sess)) {
			continue // the identity field does not match but the connection is there: the session decides, and the person is in the room
		}
		age := now - joinedAt
		if age < s.timers.PresenceGrace.Milliseconds() {
			// Grace for a new join: presence not yet synchronized is normal. Only when someone is still not seen after twice the documented delay
			// is it recorded for observation: neither killing by mistake nor letting an anomaly of the snapshot pipeline pass unnoticed.
			if age > 30_000 {
				logger.Warnf("[Scanner] reconcile absence within grace, skip callId=%s user=%s ageMs=%d snapUsers=%d",
					c.CallID, logmask.Pubkey(user), age, len(snap.Participants))
			}
			continue
		}
		// A synthesized left must leave a trace: it goes through the same convergence path as a real webhook but has no HTTP
		// access log, and without a log line a wrongful kill by reconciliation would be completely invisible in the logs (the biggest obstacle for a post-mortem).
		logger.Warnf("[Scanner] reconcile synthesize left callId=%s user=%s ageMs=%d snapUsers=%d",
			c.CallID, logmask.Pubkey(user), age, len(snap.Participants))
		s.ApplyFact(ctx, &mediaprovider.Fact{
			Kind: mediaprovider.FactParticipantLeft, Room: mediaprovider.RoomRef{Name: c.CallID},
			UserID: user, Session: mediaprovider.SessionID(sess), OccurredAt: snap.TakenAt,
			ProviderEventID: "reconcile:" + c.CallID + ":" + sess,
		})
	}
	// Empty-room fallback entry: an invitation expiring naturally has no dedicated timer, and "the last person alone +
	// all invitations expired" can only be discovered by the reconciliation period; the two synchronous entries left/decline do not cover it.
	s.graceLonelyGroup(ctx, c, logger)
}

// graceLonelyGroup: the empty-room entry of the reconciliation period: an ACTIVE group call that already meets the empty-room definition
// (in the room <= 1 and no valid invitation) enters the 60s grace period. A cheap pre-check is made outside the transaction and re-checked inside it.
func (s *Service) graceLonelyGroup(ctx *apicontext.ApiContext, c *call.Call, logger *log.ContextLogger) {
	if c.CallType != call.CallTypeGroup || c.State != call.StateActive {
		return
	}
	now := s.now()
	empty, err := s.groupRoomEmpty(ctx, nil, c.CallID, now)
	if err != nil {
		reconcileReadFailed(logger, "lonely group check", c.CallID, err)
		return
	}
	if !empty {
		return
	}
	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		reconcileReadFailed(logger, "lonely group begin tx", c.CallID, err)
		return
	}
	defer func() { _ = tx.Rollback() }()
	locked, err := s.CallRepo.Lock(ctx, tx, c.CallID)
	if err != nil {
		reconcileReadFailed(logger, "lonely group lock", c.CallID, err)
		return
	}
	if locked.State != call.StateActive {
		return
	}
	if err := s.enterEmptyGraceIfDue(ctx, tx, locked, call.SourceDeadline, "", "", "", now); err != nil {
		logger.Warnf("[Scanner] lonely group enter grace failed callId=%s: %s", c.CallID, log.SafeErr(err))
		return
	}
	if locked.State != call.StateEmptyGrace {
		return // the re-check inside the transaction failed (someone is just joining / a new invitation), not committing is harmless
	}
	if err := tx.Commit(); err != nil {
		logger.Warnf("[Scanner] lonely group grace commit failed callId=%s: %s", c.CallID, log.SafeErr(err))
		return
	}
	logger.Infof("[Scanner] lonely group entered empty grace callId=%s deadline=%d", c.CallID, locked.GraceDeadlineAt)
}

// snapshotAnomaly decides whether a presence snapshot contains a participant that cannot be attributed.
//
// There are two pieces of attribution evidence by strength (the identity fields of the snapshot can be truncated by the provider, see IdentityMatches):
//  1. the session id matches any known session of this call (including LEFT/SUPERSEDED): exact;
//  2. the identity field matches a member identity by IdentityMatches (1v1: both parties; for a group no roster is at hand, so only the session counts,
//     and a participant who has just joined whose webhook has not arrived makes the whole call skipped in this tick: better to check again 30s later than to kill by mistake).
//
// If any participant cannot be attributed, the snapshot does not match our identity system, and the "absence" it reports
// is likewise untrusted. An empty string means the snapshot is trusted; otherwise the log reason is returned (ids are shown truncated, never in full).
func snapshotAnomaly(c *call.Call, snap mediaprovider.Presence, knownSess map[string]bool) string {
	for _, part := range snap.Participants {
		if knownSess[string(part.Session)] {
			continue
		}
		if c.CallType == call.CallTypeOneToOne &&
			(mediaprovider.IdentityMatches(part.UserID, c.CallerPubkey) ||
				mediaprovider.IdentityMatches(part.UserID, c.CalleePubkey)) {
			continue
		}
		return fmt.Sprintf("participant session=%.12s userId=%s unattributable (%d in snap)",
			part.Session, logmask.Pubkey(part.UserID), len(snap.Participants))
	}
	return ""
}

// roomVanished: reconciliation found that the room no longer exists -> fallback terminal state room_unavailable.
func (s *Service) roomVanished(ctx *apicontext.ApiContext, pre *call.Call) {
	var members []string
	if pre.CallType == call.CallTypeGroup {
		members, _ = s.conv.GroupMembers(ctx, pre.GroupID)
	}
	now := s.now()
	var p pending

	tx := s.beginExpireTx(ctx, "roomVanished", pre.CallID)
	if tx == nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	c, err := s.CallRepo.Lock(ctx, tx, pre.CallID)
	if err != nil || c.State.Terminal() {
		s.warnExpire(ctx, "roomVanished", pre.CallID, err)
		return
	}
	to := call.StateFailed
	if c.State == call.StateConnected || c.State == call.StateActive || c.State == call.StateEmptyGrace {
		to = call.StateEnded
	}
	t := termination{to: to, reason: call.ReasonRoomUnavailable, source: call.SourcePresence}
	ver, ok, err := s.terminate(ctx, tx, c, t, now)
	if err != nil || !ok {
		s.warnExpire(ctx, "roomVanished", pre.CallID, err)
		return
	}
	switch {
	case c.CallType == call.CallTypeOneToOne:
		addDMEnd(&p, c, to, ver, now.UnixMilli(), "")
	case c.State != call.StateCreating:
		// The terminal state carried by the event matches what is persisted; a group that dies during CREATING (persisted as FAILED) is not notified, the same basis as
		// finalizeProviderUnavailable: the whole group never saw this call.
		p.add(members, "", evEnd(c, to, ver, now.UnixMilli(), snapView{}))
		s.addGroupMissed(ctx, tx, &p, c, to, ver, now)
	}
	s.commitExpireTx(ctx, tx, "roomVanished", pre.CallID, &p)
}
