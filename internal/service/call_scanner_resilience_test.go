package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// This file pins the behaviour of the scanner when the provider fails / becomes slow:
//   - a failed query of the final judgement on expiry no longer pushes the deadline back, and when the give-up window runs out it falls back to provider_unavailable;
//   - a query failure on one instance must not make other instances unable to see this expired call (multiple instances);
//   - presence reconciliation and the deadline scan do not block each other, and reconciliation runs per call concurrently.

// eventsFor takes only the events of this call (the sink is fixture-level, and scanOnce also processes calls left in the database by other tests).
func eventsFor(f *fixture, cmd, callID string) []Delivery {
	var out []Delivery
	for _, d := range f.sink.byCmd(cmd) {
		if d.Event.CallID == callID {
			out = append(out, d)
		}
	}
	return out
}

// The snapshot keeps failing: the deadline keeps its original value (no longer pushed back by +2s each time), and the state is kept within the window;
// beyond SnapshotGiveUp (default 60s) -> FAILED (provider_unavailable), room deletion is enqueued, the caller receives call.end,
// the callee (who never rang) is not disturbed, and the active slots are released.
func TestSnapshotFailureKeepsDeadlineThenGivesUp(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	ddl := f.call(t, callID).FirstJoinDeadlineAt

	f.prov.mu.Lock()
	f.prov.snapErr = errors.New("provider down")
	f.prov.mu.Unlock()

	f.clock.Advance(f.svc.timers.FirstJoin + time.Second)
	f.svc.scanOnce(ctx)
	c := f.call(t, callID)
	if c.State != call.StateCallerJoining || c.FirstJoinDeadlineAt != ddl {
		t.Fatalf("after a failure the state and the original deadline should be kept: state=%s ddl %d -> %d", c.State, ddl, c.FirstJoinDeadlineAt)
	}

	// Another failure within the window: still no advance and no push-back.
	f.clock.Advance(30 * time.Second)
	f.svc.scanOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateCallerJoining || c.FirstJoinDeadlineAt != ddl {
		t.Fatalf("retrying should continue within the window: %s ddl=%d", c.State, c.FirstJoinDeadlineAt)
	}
	if n := len(eventsFor(f, CmdEnd, callID)); n != 0 {
		t.Fatalf("the call must not end within the window, got %d call.end", n)
	}

	// Past the give-up window (> 60s from the original deadline).
	f.clock.Advance(31 * time.Second)
	f.svc.scanOnce(ctx)
	c = f.call(t, callID)
	if c.State != call.StateFailed || c.EndReason != call.ReasonProviderUnavailable {
		t.Fatalf("want FAILED(provider_unavailable), got %s(%s)", c.State, c.EndReason)
	}
	if !hasTask(t, f, "room", callID) {
		t.Fatal("the fallback terminal state must also delete the room")
	}
	ends := eventsFor(f, CmdEnd, callID)
	if len(ends) != 1 || len(ends[0].Targets) != 1 || ends[0].Targets[0] != caller {
		t.Fatalf("only the caller is notified (the callee never rang), got %+v", ends)
	}
	if _, err := f.svc.SlotRepo.CallIDOfUser(ctx, nil, caller); err == nil {
		t.Fatal("the active slots must be released, otherwise neither side can call")
	}
	// The failure record is cleared with the terminal state and leaves no residue in memory.
	f.svc.snapFailMu.Lock()
	_, left := f.svc.snapFails[snapFailureKey(callID, "first_join_deadline_at")]
	f.svc.snapFailMu.Unlock()
	if left {
		t.Fatal("the failure record should be cleared after giving up")
	}
}

// A call that was connected (final judgement of leave_confirm) with the provider persistently unavailable -> ENDED (provider_unavailable), and both parties receive call.end.
func TestSnapshotFailureOnConnectedCallEnds(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	callID, caller, callee := connectDM(t, f)
	f.leftFact(t, callID, callee, "s-callee")
	if c := f.call(t, callID); c.LeaveConfirmDeadlineAt == 0 {
		t.Fatal("precondition: the callee leaving the room should set leave_confirm")
	}
	f.prov.mu.Lock()
	f.prov.snapErr = errors.New("provider down")
	f.prov.mu.Unlock()

	f.clock.Advance(f.svc.timers.LeaveConfirm + time.Second)
	f.svc.scanOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("it should stay CONNECTED within the window, got %s", c.State)
	}
	f.clock.Advance(f.svc.timers.SnapshotGiveUp)
	f.svc.scanOnce(ctx)
	c := f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonProviderUnavailable {
		t.Fatalf("want ENDED(provider_unavailable), got %s(%s)", c.State, c.EndReason)
	}
	got := map[string]bool{}
	for _, d := range eventsFor(f, CmdEnd, callID) {
		for _, tg := range d.Targets {
			got[tg] = true
		}
	}
	if !got[caller] || !got[callee] {
		t.Fatalf("both parties should receive call.end, got %v", got)
	}
}

// The LookupRoom of creation convergence is likewise bound by the give-up window (it used to simply return on failure and would retry forever).
func TestCreatingLookupFailureGivesUp(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	// The room-creation response is lost: the room was created at the provider, the row has no room_url, and it stays CREATING.
	f.prov.mu.Lock()
	f.prov.failAfterCreate = true
	f.prov.mu.Unlock()
	if _, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil); bizErr == nil {
		t.Fatal("precondition: a lost response should return CALL_CREATING")
	}
	callID, err := f.svc.SlotRepo.CallIDOfUser(ctx, nil, caller)
	if err != nil {
		t.Fatalf("slot: %v", err)
	}
	// The snapshot can be queried (the room exists) while the URL lookup keeps failing: use a wrapper that makes only LookupRoom fail.
	f.svc.provider = lookupFails{f.prov}

	f.clock.Advance(f.svc.timers.Creating + time.Second)
	f.svc.scanOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateCreating {
		t.Fatalf("it should stay CREATING within the window, got %s", c.State)
	}
	f.clock.Advance(f.svc.timers.SnapshotGiveUp)
	f.svc.scanOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateFailed || c.EndReason != call.ReasonProviderUnavailable {
		t.Fatalf("want FAILED(provider_unavailable), got %s(%s)", c.State, c.EndReason)
	}
	// The row has no room_url, but the room has already been created at the provider: a room deletion task must be added by room name.
	if !hasTask(t, f, "room", callID) {
		t.Fatal("giving up during CREATING must also delete a room that may already have been created")
	}
}

type lookupFails struct{ *fakeProvider }

func (lookupFails) LookupRoom(*apicontext.ApiContext, string) (mediaprovider.RoomRef, error) {
	return mediaprovider.RoomRef{}, errors.New("lookup down")
}

// Multiple instances: a snapshot failure on instance A (for example its own outbound network being broken) must not make instance B unable to see this expired call.
// If each failure pushed the deadline back by 2s (a database write), this call would no longer be in the expired set when B scans at the same moment.
func TestSnapshotFailureOnOneInstanceDoesNotStarveAnother(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)

	// Instance B: same database, same clock, the provider works, and the caller is in the room in the snapshot.
	provB := newFakeProvider()
	provB.rooms[callID] = true
	provB.presence[callID] = mediaprovider.Presence{RoomExists: true, Participants: []mediaprovider.Participant{
		{UserID: caller, Session: "s-caller", JoinedAt: f.clock.Now()},
	}}
	sinkB := &captureSink{}
	svcB := New(Options{
		Repos: Repos{
			Call: f.svc.CallRepo, Slot: f.svc.SlotRepo, Transition: f.svc.TransitionRepo,
			Session: f.svc.SessionRepo, Invite: f.svc.InviteRepo, Webhook: f.svc.WebhookRepo,
			RoomDelete: f.svc.RoomDeleteRepo, NostrTask: f.svc.NostrTaskRepo,
		},
		Provider: provB, Events: sinkB, Conversation: f.conv, Nostr: nopNostr{}, GroupMax: 4, Now: f.clock.Now,
	})

	f.prov.mu.Lock()
	f.prov.snapErr = errors.New("instance A egress broken")
	f.prov.mu.Unlock()
	f.clock.Advance(f.svc.timers.FirstJoin + time.Second)

	f.svc.scanOnce(ctx) // A: the query fails, no advance and no push-back
	if c := f.call(t, callID); c.State != call.StateCallerJoining {
		t.Fatalf("A should not advance, got %s", c.State)
	}
	svcB.scanOnce(ctx) // B: scans at the same moment, sees it as usual and makes the normal final judgement
	c := f.call(t, callID)
	if c.State != call.StateRinging {
		t.Fatalf("B should make up RINGING, got %s(%s)", c.State, c.EndReason)
	}
	incoming := 0
	for _, d := range sinkB.byCmd(CmdIncoming) {
		if d.Event.CallID == callID {
			incoming++
		}
	}
	if incoming != 1 {
		t.Fatalf("B should send one incoming call, got %d", incoming)
	}
}

// Reconciliation runs per call with bounded concurrency: with 8 snapshots of 200ms each, serial takes 1.6s, and concurrent should be close to one latency.
func TestReconcileSnapshotsConcurrently(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	const n, lat = 8, 200 * time.Millisecond
	f.prov.mu.Lock()
	f.prov.snapDelay = lat
	f.prov.mu.Unlock()
	for i := 0; i < n; i++ {
		res, bizErr := f.svc.CreateCall(ctx, Actor{randHex(t), "dc"}, ChatTypeDM, randHex(t), false, nil)
		if bizErr != nil {
			t.Fatalf("create: %+v", bizErr)
		}
		f.prov.mu.Lock()
		f.prov.slowRooms[res.Data["callId"].(string)] = true
		f.prov.mu.Unlock()
	}
	start := time.Now()
	f.svc.reconcileOnce(ctx)
	elapsed := time.Since(start)
	if elapsed >= n*lat/2 {
		t.Fatalf("reconciliation should be concurrent: %d calls x %v, actual %v (serial ~ %v)", n, lat, elapsed, n*lat)
	}
	t.Logf("reconcile %d slow calls: %v (serial would be ≈%v)", n, elapsed, n*lat)
}

// The deadline scan is not held up by reconciliation: when reconciliation is stuck on a slow snapshot, a ringing timeout still converges within one scan period.
// If both ran in the same goroutine the scan would have to wait for that 0.8s of reconciliation to end (the assertion requires convergence within 0.5s).
func TestDeadlineScanNotBlockedByReconcile(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()

	// The slow one: already connected, with no deadline at all, only queried for snapshots by reconciliation.
	slowID, _, _ := connectDM(t, f)
	// The one that will time out: RINGING.
	caller, callee := randHex(t), randHex(t)
	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	ringID := res.Data["callId"].(string)
	f.joinedFact(t, ringID, caller, "s-caller")
	if c := f.call(t, ringID); c.State != call.StateRinging {
		t.Fatalf("precondition: should be RINGING, got %s", c.State)
	}

	f.prov.mu.Lock()
	f.prov.snapDelay = 800 * time.Millisecond
	f.prov.slowRooms[slowID] = true
	f.prov.mu.Unlock()

	svc := New(Options{
		Repos: Repos{
			Call: f.svc.CallRepo, Slot: f.svc.SlotRepo, Transition: f.svc.TransitionRepo,
			Session: f.svc.SessionRepo, Invite: f.svc.InviteRepo, Webhook: f.svc.WebhookRepo,
			RoomDelete: f.svc.RoomDeleteRepo, NostrTask: f.svc.NostrTaskRepo,
		},
		Provider: f.prov, Events: f.sink, Conversation: f.conv, Nostr: nopNostr{}, GroupMax: 4, Now: f.clock.Now,
		Timers: call.Timers{ScanEvery: 20 * time.Millisecond, Reconcile: 20 * time.Millisecond},
	})
	f.clock.Advance(svc.timers.Ring + time.Second)

	loopCtx := apicontext.New()
	cancelCtx, cancel := context.WithCancel(context.Background())
	loopCtx.Context = cancelCtx
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); svc.RunReconciler(loopCtx) }()
	time.Sleep(60 * time.Millisecond) // let reconciliation start first and get stuck on the slow snapshot
	start := time.Now()
	go func() { defer wg.Done(); svc.RunScanner(loopCtx) }()
	defer func() { cancel(); wg.Wait() }()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if c := f.call(t, ringID); c.State == call.StateMissed {
			t.Logf("ring timeout converged in %v while reconcile was blocked", time.Since(start))
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("when reconciliation is stuck a ringing timeout should still converge as usual, got %s", f.call(t, ringID).State)
}
