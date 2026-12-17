package service

import (
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// Full flow: create -> caller joins the room (webhook) -> ringing -> accept -> callee joins the room -> connected -> hang up.
func TestDMFullFlow(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	callerDev, calleeDev := "dev-caller", "dev-callee"

	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, callerDev}, ChatTypeDM, callee, true, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	if res.Data["state"] != call.StateCallerJoining || res.Data["token"] == "" {
		t.Fatalf("bad create result: %+v", res.Data)
	}

	// Caller-joined webhook -> RINGING + incoming-call event (callee only).
	f.joinedFact(t, callID, caller, "sess-caller")
	c := f.call(t, callID)
	if c.State != call.StateRinging || c.RingDeadlineAt == 0 {
		t.Fatalf("want RINGING with deadline, got %+v", c)
	}
	incoming := f.sink.byCmd(CmdIncoming)
	if len(incoming) != 1 || incoming[0].Targets[0] != callee {
		t.Fatalf("incoming event: %+v", incoming)
	}

	// Accept: the CAS wins and credentials are signed locally.
	res, bizErr = f.svc.AcceptCall(ctx, Actor{callee, calleeDev}, callID)
	if bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	if res.Data["state"] != call.StateAnswered || res.Data["joinDeadlineAt"] == nil {
		t.Fatalf("bad accept result: %+v", res.Data)
	}

	// The callee joins the room -> CONNECTED, with connected_at taken as the later join time.
	f.clock.Advance(2 * time.Second)
	f.joinedFact(t, callID, callee, "sess-callee")
	c = f.call(t, callID)
	if c.State != call.StateConnected || c.ConnectedAt == 0 {
		t.Fatalf("want CONNECTED, got %+v", c)
	}

	// Hang up: ENDED (hangup), slots released, room deletion and the Nostr task enqueued.
	res, bizErr = f.svc.EndCall(ctx, Actor{caller, callerDev}, callID)
	if bizErr != nil {
		t.Fatalf("end: %+v", bizErr)
	}
	// The data of /end is always {}: the terminal state and reason are persisted on the server only, and the client converges through the call.end event.
	if len(res.Data) != 0 {
		t.Fatalf("the data of /end is always {}, got %+v", res.Data)
	}
	if c := f.call(t, callID); c.State != call.StateEnded || c.EndReason != call.ReasonHangup {
		t.Fatalf("bad end ruling: %s(%s)", c.State, c.EndReason)
	}
	if _, err := f.svc.SlotRepo.CallIDOfUser(ctx, nil, caller); err != repo.ErrNotFound {
		t.Fatal("caller slot must be released")
	}
	if !hasTask(t, f, "room", callID) {
		t.Fatal("room delete task expected")
	}
	if !hasTask(t, f, "nostr", callID) {
		t.Fatal("nostr task expected (reached RINGING)")
	}
}

// Mutual dial: whoever commits first wins, and the losing side gets **CALL_GLARE_LOST** instead of busy.
//
// The two must be kept apart: CALLEE_BUSY means "the other party is in a call with a third party", while in a mutual dial the call occupying the slot
// is exactly the call the peer placed to me. Merging them into one code would force the client to add a branch "first check whether this peer has an incoming-call UI locally",
// and there is no guarantee whether the incoming call or the error arrives first: if the check finds nothing a busy notice pops up and the incoming call rings a second later.
func TestGlare(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a, b := randHex(t), randHex(t)

	if _, bizErr := f.svc.CreateCall(ctx, Actor{a, "da"}, ChatTypeDM, b, false, nil); bizErr != nil {
		t.Fatalf("first create: %+v", bizErr)
	}
	_, bizErr := f.svc.CreateCall(ctx, Actor{b, "db"}, ChatTypeDM, a, false, nil)
	if bizErr == nil {
		t.Fatal("second create must fail")
	}
	if bizErr.Code != xerror.CodeCallGlareLost {
		t.Fatalf("want CALL_GLARE_LOST(8613), got %d", bizErr.Code)
	}
	// data.callId is **the winning call**: the client uses it to match the incoming call that arrives later, without guessing by pubkey.
	if bizErr.CallID == "" {
		t.Fatal("glare lost must carry the winning call for client convergence")
	}
}

// Self-collision reuse after a crash: same person + same callee + same device + CALLER_JOINING -> the same call is reused.
// The idempotency anchor is the unique index on active slots and the client sends no key: a redial naturally hits the slot it occupies itself.
func TestSelfCollisionReuse(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res1, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dev1"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res1.Data["callId"].(string)
	ver1 := int64(res1.Data["stateVersion"].(int64))

	// Redial from the same device after a crash -> the same call is reused.
	res2, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dev1"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("reuse create: %+v", bizErr)
	}
	// The response no longer carries a reused flag: the client can tell from state / stateVersion,
	// and one more boolean would only add one more branch.
	if res2.Data["callId"] != callID {
		t.Fatalf("want reuse of %s, got %+v", callID, res2.Data)
	}
	if _, ok := res2.Data["reused"]; ok {
		t.Fatal("reused has been removed from the contract and must not appear in the response any more")
	}
	if v2 := res2.Data["stateVersion"].(int64); v2 <= ver1 {
		t.Fatalf("reuse must bump version: %d → %d", ver1, v2)
	}

	// Redial from another device -> CALLER_BUSY (not reused).
	_, bizErr = f.svc.CreateCall(ctx, Actor{caller, "dev2"}, ChatTypeDM, callee, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCallerBusy {
		t.Fatalf("other device must get CALLER_BUSY, got %+v", bizErr)
	}
}

// The provider has created the room but the response was lost: a resend must not create a second call and must reattach to the original one.
// With no idempotency key this is guaranteed by the unique index on active slots: the resend hits the slot it occupies itself and takes self-collision reuse.
func TestDMCreateRetryResumesAfterLostProviderResponse(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	actor := Actor{caller, "dev-caller"}

	f.prov.failAfterCreate = true
	_, firstErr := f.svc.CreateCall(ctx, actor, ChatTypeDM, callee, true, nil)
	if firstErr == nil || firstErr.Code != xerror.CodeCallCreating {
		t.Fatalf("first create must be undetermined, got %+v", firstErr)
	}
	if firstErr.CallID == "" {
		t.Fatal("undetermined create must expose its persisted callId")
	}
	callID := firstErr.CallID

	// The failed room creation released the lease, so a resend can take over and continue immediately.
	res, bizErr := f.svc.CreateCall(ctx, actor, ChatTypeDM, callee, true, nil)
	if bizErr != nil {
		t.Fatalf("retry continuation: %+v", bizErr)
	}
	if res.Data["callId"] != callID || res.Data["token"] == "" {
		t.Fatalf("retry must issue credential for %s, got %+v", callID, res.Data)
	}

	// Only this one call should exist: a resend must never take the slot once more / create another one.
	if c := f.call(t, callID); c.State != call.StateCallerJoining {
		t.Fatalf("want CALLER_JOINING, got %+v", c.State)
	}
}

// The same for groups: the resend hits uk_calls_active_group and reattaches to the same group call.
func TestGroupCreateRetryResumesPersistedCall(t *testing.T) {
	owner, member := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, member}})
	ctx := apicontext.New()
	actor := Actor{owner, "dev-owner"}

	f.prov.failNext = true
	_, firstErr := f.svc.CreateCall(ctx, actor, ChatTypeGroup, group, false, []string{member})
	if firstErr == nil || firstErr.Code != xerror.CodeGroupCallCreating || firstErr.CallID == "" {
		t.Fatalf("first group create must be undetermined with callId, got %+v", firstErr)
	}

	res, bizErr := f.svc.CreateCall(ctx, actor, ChatTypeGroup, group, false, []string{member})
	if bizErr != nil {
		t.Fatalf("group retry continuation: %+v", bizErr)
	}
	if res.Data["callId"] != firstErr.CallID || res.Data["token"] == "" {
		t.Fatalf("retry must finish original group call %s, got %+v", firstErr.CallID, res.Data)
	}
	if _, ok := res.Data["reused"]; ok {
		t.Fatal("reused has been removed from the contract")
	}
}

// Creation continuation lease: while the lease is valid a resend can only get "in progress"; only after it is released may one resend take over.
// This is the semantics that used to be expressed by an idempotency record table, with the anchor moved to the calls row itself.
func TestCreationLeaseGuardsTakeover(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	actor := Actor{caller, "dev-caller"}

	// Room creation is stuck (neither succeeds nor releases the lease): simulated by a path other than failAfterCreate:
	// first fail normally to obtain the callID, then extend the lease by hand to simulate "the first request is still running".
	f.prov.failNext = true
	_, firstErr := f.svc.CreateCall(ctx, actor, ChatTypeDM, callee, false, nil)
	if firstErr == nil || firstErr.CallID == "" {
		t.Fatalf("want undetermined create with callId, got %+v", firstErr)
	}
	callID := firstErr.CallID

	now := f.clock.Now()
	if _, err := f.svc.CallRepo.TakeCreationLease(ctx, nil, callID, now, now.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	_, bizErr := f.svc.CreateCall(ctx, actor, ChatTypeDM, callee, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCallCreating {
		t.Fatalf("live lease must make retry wait, got %+v", bizErr)
	}

	// The lease expires -> the resend takes over and completes the room creation.
	f.clock.Advance(31 * time.Second)
	res, bizErr := f.svc.CreateCall(ctx, actor, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("expired lease must allow takeover: %+v", bizErr)
	}
	if res.Data["callId"] != callID {
		t.Fatalf("takeover must resume original call %s, got %+v", callID, res.Data)
	}
}

// A resend without an idempotency key does not produce a second call: two consecutive creations land on the same callId.
func TestCreateRetryDoesNotDuplicate(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	actor := Actor{caller, "dev"}

	res1, bizErr := f.svc.CreateCall(ctx, actor, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	res2, bizErr := f.svc.CreateCall(ctx, actor, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("retry: %+v", bizErr)
	}
	if res1.Data["callId"] != res2.Data["callId"] {
		t.Fatalf("retry must not create a second call: %v vs %v", res1.Data["callId"], res2.Data["callId"])
	}
}

// Multi-device accept arbitration + re-fetch after a crash.
func TestAcceptCASAndReissue(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")

	// Device 1 wins.
	r1, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "dev1"}, callID)
	if bizErr != nil {
		t.Fatalf("dev1 accept: %+v", bizErr)
	}
	ddl1 := r1.Data["joinDeadlineAt"].(int64)

	// Device 2 -> CALL_ALREADY_ANSWERED (with convergence information).
	_, bizErr = f.svc.AcceptCall(ctx, Actor{callee, "dev2"}, callID)
	if bizErr == nil || bizErr.Code != xerror.CodeCallAlreadyAnswered {
		t.Fatalf("dev2 must get 8606, got %+v", bizErr)
	}

	// Device 1 crashes and restarts and re-fetches: succeeds idempotently, the join window is reset and the version is incremented.
	f.clock.Advance(3 * time.Second)
	r2, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "dev1"}, callID)
	if bizErr != nil {
		t.Fatalf("dev1 reissue: %+v", bizErr)
	}
	if r2.Data["joinDeadlineAt"].(int64) <= ddl1 {
		t.Fatal("reissue must reset join deadline")
	}
	if r2.Data["token"] == r1.Data["token"] {
		t.Fatal("reissue must issue a fresh credential")
	}

	// Device 2 is still refused (the CAS arbitration is not weakened at all).
	if _, bizErr = f.svc.AcceptCall(ctx, Actor{callee, "dev2"}, callID); bizErr == nil || bizErr.Code != xerror.CodeCallAlreadyAnswered {
		t.Fatalf("dev2 still 8606, got %+v", bizErr)
	}
}

// /end arbitration matrix: decline / cancel / publish window.
func TestEndRuling(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()

	// The callee declines (RINGING) -> REJECTED, and since it reached RINGING a Nostr task is written.
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")
	if _, bizErr := f.svc.EndCall(ctx, Actor{callee, "de"}, callID); bizErr != nil {
		t.Fatalf("reject: %+v", bizErr)
	}
	if c := f.call(t, callID); c.State != call.StateRejected || c.EndReason != call.ReasonReject {
		t.Fatalf("reject ruling: %s(%s)", c.State, c.EndReason)
	}
	if !hasTask(t, f, "nostr", callID) {
		t.Fatal("rejected call reached RINGING → nostr task expected")
	}

	// The caller cancels (CALLER_JOINING, not in the publish window) -> CANCELED, no Nostr task is written.
	caller2, callee2 := randHex(t), randHex(t)
	res2, _ := f.svc.CreateCall(ctx, Actor{caller2, "dc"}, ChatTypeDM, callee2, false, nil)
	callID2 := res2.Data["callId"].(string)
	if _, bizErr := f.svc.EndCall(ctx, Actor{caller2, "dc"}, callID2); bizErr != nil {
		t.Fatalf("cancel: %+v", bizErr)
	}
	if c := f.call(t, callID2); c.State != call.StateCanceled {
		t.Fatalf("cancel ruling: %s", c.State)
	}
	if hasTask(t, f, "nostr", callID2) {
		t.Fatal("CALLER_JOINING cancel must not publish nostr record (outside the publish window)")
	}

	// A non-participant -> CALL_STATE_INVALID.
	if _, bizErr := f.svc.EndCall(ctx, Actor{randHex(t), "dx"}, callID); bizErr == nil || bizErr.Code != xerror.CodeCallStateInvalid {
		t.Fatalf("stranger end: %+v", bizErr)
	}
}

// webhook deduplication: the same provider event id takes effect exactly once.
func TestWebhookDedup(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)

	fact := &mediaprovider.Fact{
		Kind: mediaprovider.FactParticipantJoined, Room: mediaprovider.RoomRef{Name: callID},
		UserID: caller, Session: "s1", OccurredAt: f.clock.Now(), ProviderEventID: "dup-evt-1",
	}
	f.svc.ApplyFact(ctx, fact)
	v1 := f.call(t, callID).StateVersion
	f.svc.ApplyFact(ctx, fact) // duplicate delivery
	if v2 := f.call(t, callID).StateVersion; v2 != v1 {
		t.Fatalf("duplicate webhook must be no-op: %d → %d", v1, v2)
	}
	if len(f.sink.byCmd(CmdIncoming)) != 1 {
		t.Fatal("duplicate webhook must not re-ring")
	}
}

// Session replacement (enforce_unique_user_ids): left(old) arriving after joined(new) does not change the state.
func TestSessionSupersede(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s-old")
	_, _ = f.svc.AcceptCall(ctx, Actor{callee, "d1"}, callID)
	f.joinedFact(t, callID, callee, "s-callee")
	if f.call(t, callID).State != call.StateConnected {
		t.Fatal("setup: want CONNECTED")
	}

	// The caller switches networks: the new connection arrives first and the old connection left arrives later -> the state stays CONNECTED, and no leave_confirm final judgement is needed.
	f.clock.Advance(time.Second)
	f.joinedFact(t, callID, caller, "s-new")
	f.leftFact(t, callID, caller, "s-old")
	c := f.call(t, callID)
	if c.State != call.StateConnected {
		t.Fatalf("supersede must keep CONNECTED, got %s", c.State)
	}
	if c.LeaveConfirmDeadlineAt != 0 {
		t.Fatalf("left of superseded session must not arm leave_confirm, got %d", c.LeaveConfirmDeadlineAt)
	}

	ctxJoined, _ := f.svc.SessionRepo.JoinedUsers(ctx, nil, callID)
	if len(ctxJoined) != 2 {
		t.Fatalf("want 2 joined users, got %v", ctxJoined)
	}
}

// Leaving the room -> leave_confirm -> final judgement ENDED (network).
func TestLeaveConfirmVerdict(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")
	_, _ = f.svc.AcceptCall(ctx, Actor{callee, "d1"}, callID)
	f.joinedFact(t, callID, callee, "s2")

	// The callee drops (a real leave, no replacement session).
	f.leftFact(t, callID, callee, "s2")
	c := f.call(t, callID)
	if c.State != call.StateConnected || c.LeaveConfirmDeadlineAt == 0 {
		t.Fatalf("want CONNECTED with leave_confirm armed, got %+v", c)
	}

	// The snapshot confirms the callee is not in the room -> final judgement ENDED (network).
	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{RoomExists: true, Participants: []mediaprovider.Participant{
		{UserID: caller, Session: "s1", JoinedAt: f.clock.Now()},
	}}
	f.prov.mu.Unlock()
	f.clock.Advance(6 * time.Second)
	f.svc.expireLeaveConfirm(ctx, callID)

	c = f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonNetwork {
		t.Fatalf("want ENDED(network), got %s(%s)", c.State, c.EndReason)
	}
}

// Ring timeout scan -> MISSED; both parties receive the stop-ringing event.
func TestRingTimeout(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")

	f.clock.Advance(46 * time.Second)
	f.svc.expireRing(ctx, callID)
	c := f.call(t, callID)
	if c.State != call.StateMissed || c.EndReason != call.ReasonTimeout {
		t.Fatalf("want MISSED(timeout), got %s(%s)", c.State, c.EndReason)
	}
	if _, err := f.svc.SlotRepo.CallIDOfUser(ctx, nil, callee); err != repo.ErrNotFound {
		t.Fatal("slots must be released on MISSED")
	}
}

// meeting.ended: CONNECTED -> ENDED (meeting_ended) and a mandatory room deletion task.
func TestMeetingEnded(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")
	_, _ = f.svc.AcceptCall(ctx, Actor{callee, "d1"}, callID)
	f.joinedFact(t, callID, callee, "s2")

	f.svc.ApplyFact(ctx, &mediaprovider.Fact{
		Kind: mediaprovider.FactSessionEnded, Room: mediaprovider.RoomRef{Name: callID},
		OccurredAt: f.clock.Now(), ProviderEventID: "evt-ended",
	})
	c := f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonMeetingEnded || c.EndedAt == 0 {
		t.Fatalf("want ENDED(meeting_ended) with endedAt, got %+v", c)
	}
	if !hasTask(t, f, "room", callID) {
		t.Fatal("meeting.ended terminal must enqueue room delete (mandatory)")
	}
}

// Group: conflict reuse on creation / activation notification / accept clears the invitation / decline / empty-room grace period.
func TestGroupLifecycle(t *testing.T) {
	owner, m1, m2, outsider := randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t) // the group ID is a 64-character HEX; conversationId is the groupId
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()
	conv := group

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, conv, false, []string{m1, m2})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)

	// The group already has an active call: another member creating again -> reuse.
	res2, bizErr := f.svc.CreateCall(ctx, Actor{m1, "d1"}, ChatTypeGroup, conv, true, nil)
	if bizErr != nil || res2.Data["callId"] != callID {
		t.Fatalf("group reuse: %+v %+v", res2, bizErr)
	}

	// A non-group member creating -> NOT_GROUP_MEMBER.
	if _, bizErr := f.svc.CreateCall(ctx, Actor{outsider, "dx"}, ChatTypeGroup, conv, false, nil); bizErr == nil || bizErr.Code != xerror.CodeNotGroupMember {
		t.Fatalf("outsider create: %+v", bizErr)
	}

	// The initiator joins the room -> ACTIVE + invitation ringing + banner (the other members are not disturbed).
	f.joinedFact(t, callID, owner, "s-owner")
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("want ACTIVE, got %s", c.State)
	}
	// A group invitation shares call.incoming with a 1v1 incoming call, told apart by the chatType in the payload.
	if n := len(f.sink.byCmd(CmdIncoming)); n != 2 {
		t.Fatalf("want 2 invite events, got %d", n)
	}

	// m1 joins: through the merged /accept (there is no separate /join any more), issuing credentials + clearing the person's own invitation.
	rj, bizErr := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID)
	if bizErr != nil {
		t.Fatalf("group accept: %+v", bizErr)
	}
	// The group branch carries roomExpAt (the final value) and no joinDeadlineAt; the ringing array has been removed.
	if rj.Data["roomExpAt"] == nil {
		t.Fatalf("group accept must return roomExpAt, got %+v", rj.Data)
	}
	if _, ok := rj.Data["joinDeadlineAt"]; ok {
		t.Fatal("a group join has no join deadline and must not send joinDeadlineAt")
	}
	if _, ok := rj.Data["ringing"]; ok {
		t.Fatal("ringing has been removed from the contract and is now expressed by the members of the active snapshot")
	}

	// m2 declines: only the person's own invitation is cleared. m1 accepted but has not joined the room yet: accepting **no longer** clears the invitation row, and that row is still a
	// valid invitation, so the room does not count as empty (in the room <= 1 and no valid invitation) and stays ACTIVE. The response data is always an empty object.
	rd, bizErr := f.svc.EndCall(ctx, Actor{m2, "d2"}, callID)
	if bizErr != nil {
		t.Fatalf("decline: %+v", bizErr)
	}
	if len(rd.Data) != 0 {
		t.Fatalf("the data of /end is always {}, got %+v", rd.Data)
	}
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("m1 accepted but has not joined the room, which still counts as a valid invitation, so it must not enter the grace period, got %s", c.State)
	}
	// m1 has not joined the room 20s after accepting: the row expires and is cleared -> the initiator is alone with no valid invitation -> enters the grace period.
	f.clock.Advance(f.svc.timers.Join + time.Second)
	f.svc.scanOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateEmptyGrace || c.GraceDeadlineAt == 0 {
		t.Fatalf("after the accepted row expires and only the initiator is alone it should enter the empty-room grace period, got %s grace=%d", c.State, c.GraceDeadlineAt)
	}

	// m1 then joins the room (the credentials are still usable): returns to ACTIVE within the grace period and the grace deadline is cleared.
	f.joinedFact(t, callID, m1, "s-m1")
	if c := f.call(t, callID); c.State != call.StateActive || c.GraceDeadlineAt != 0 {
		t.Fatalf("joining the room within the grace period should return to ACTIVE, got %s grace=%d", c.State, c.GraceDeadlineAt)
	}

	// The owner leaves the room first -> only m1 is left alone with no invitation -> EMPTY_GRACE; m1 leaves too -> drops to zero in the grace period
	// -> **immediately** ENDED (empty_timeout), without waiting for the end of the grace period.
	f.leftFact(t, callID, owner, "s-owner")
	c := f.call(t, callID)
	if c.State != call.StateEmptyGrace || c.GraceDeadlineAt == 0 {
		t.Fatalf("being alone should enter EMPTY_GRACE, got %s grace=%d", c.State, c.GraceDeadlineAt)
	}
	f.leftFact(t, callID, m1, "s-m1")
	c = f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonEmptyTimeout {
		t.Fatalf("dropping to zero during the grace period should end immediately as ENDED(empty_timeout), got %s(%s)", c.State, c.EndReason)
	}
	// The end of a group call shares call.end with the end of a 1v1 call.
	if n := len(f.sink.byCmd(CmdEnd)); n == 0 {
		t.Fatal("want call.end event on group termination")
	}

	// The data structures are always complete: the list fields of the group create / reuse response are always arrays; every group snapshot throughout
	// (WS events and push payloads, including the terminal call.end and the cancel push) carries members.
	for _, r := range []*Result{res, res2} {
		for _, k := range []string{"members", "busyMembers"} {
			if r.Data[k] == nil {
				t.Fatalf("the group POST /calls response lacks %s: %+v", k, r.Data)
			}
		}
	}
	f.sink.mu.Lock()
	defer f.sink.mu.Unlock()
	for _, d := range f.sink.items {
		// The scan covers the whole database, and the call events of other test cases in the same database also land in this sink, so only look at this call.
		if d.Event.Cmd == CmdToast || d.Event.Data["callId"] != callID {
			continue
		}
		if m, ok := d.Event.Data["members"].([]map[string]any); !ok || m == nil {
			t.Fatalf("%s (state=%v) lacks members: %+v", d.Event.Cmd, d.Event.Data["state"], d.Event.Data)
		}
	}
}

// Full (the number of people in the room reaches GroupMax=4): joining from the banner and starting again (reusing the existing call) are both refused and no credentials are issued; a resend from someone already in the room is not limited.
func TestGroupJoinLimit(t *testing.T) {
	owner, m1, m2, m3, late := randHex(t), randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3, late}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, nil)
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")
	for _, m := range []string{m1, m2, m3} {
		if _, bizErr := f.svc.AcceptCall(ctx, Actor{m, "d"}, callID); bizErr != nil {
			t.Fatalf("join before full: %+v", bizErr)
		}
		f.joinedFact(t, callID, m, "s-"+m[:8])
	}

	if _, bizErr := f.svc.AcceptCall(ctx, Actor{late, "dl"}, callID); bizErr == nil || bizErr.Code != xerror.CodeParticipantLimitReached {
		t.Fatalf("joining from the banner when full should be refused, got %+v", bizErr)
	}
	if _, bizErr := f.svc.CreateCall(ctx, Actor{late, "dl"}, ChatTypeGroup, group, false, nil); bizErr == nil || bizErr.Code != xerror.CodeParticipantLimitReached {
		t.Fatalf("starting again when full should be refused, got %+v", bizErr)
	}
	if _, bizErr := f.svc.CreateCall(ctx, Actor{m1, "d"}, ChatTypeGroup, group, false, nil); bizErr != nil {
		t.Fatalf("a resend from someone already in the room is not limited: %+v", bizErr)
	}
}

// When accepting, people who have "accepted and are on their way into the room" also take a place (GroupMax=4); a repeated accept by the person themselves is not limited.
func TestGroupAcceptCountsJoining(t *testing.T) {
	owner, m1, m2, m3, m4 := randHex(t), randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3, m4}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")
	for _, m := range []string{m1, m2} {
		if _, bizErr := f.svc.AcceptCall(ctx, Actor{m, "d"}, callID); bizErr != nil {
			t.Fatalf("accept: %+v", bizErr)
		}
		f.joinedFact(t, callID, m, "s-"+m[:8])
	}
	// m3 / m4 were not invited and join from the banner
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m3, "d3"}, callID); bizErr != nil {
		t.Fatalf("m3 accept: %+v", bizErr)
	}
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m4, "d4"}, callID); bizErr == nil || bizErr.Code != xerror.CodeParticipantLimitReached {
		t.Fatalf("3 people in the room + 1 on the way in, the 5th person accepting should be refused, got %+v", bizErr)
	}
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m3, "d3"}, callID); bizErr != nil {
		t.Fatalf("a repeated accept by the person on the way into the room is not limited: %+v", bizErr)
	}
}

// Invitees who are ringing also take a place (GroupMax=4): with 1 person in the room + 3 ringing, an uninvited person joining from the banner is refused;
// the place of an invitee was already counted at invitation time, so they can accept as usual.
func TestGroupBannerJoinCountsRinging(t *testing.T) {
	owner, m1, m2, m3, m4 := randHex(t), randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3, m4}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1, m2, m3)
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m4, "d4"}, callID); bizErr == nil || bizErr.Code != xerror.CodeParticipantLimitReached {
		t.Fatalf("1 person in the room + 3 ringing is full, joining from the banner should be refused, got %+v", bizErr)
	}
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID); bizErr != nil {
		t.Fatalf("an invitee who is ringing accepting is not limited: %+v", bizErr)
	}
}

// When creating a group, initiator + invitees ringing this time exceeding the limit (GroupMax=4) -> the whole request is refused, with no room created and no event sent.
func TestGroupCreateChecksLimit(t *testing.T) {
	owner, m1, m2, m3, m4 := randHex(t), randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3, m4}})
	ctx := apicontext.New()

	if _, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2, m3, m4}); bizErr == nil || bizErr.Code != xerror.CodeParticipantLimitReached {
		t.Fatalf("1 + 4 people exceed the limit, creating the group should be refused, got %+v", bizErr)
	}
	if n := len(f.sink.items); n != 0 {
		t.Fatalf("no event may be sent on refusal, got %d", n)
	}
	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2, m3})
	if bizErr != nil {
		t.Fatalf("1 + 3 people is exactly full and creating the group should succeed (the previous attempt was rolled back, not reused): %+v", bizErr)
	}
	if c := f.call(t, res.Data["callId"].(string)); c.State != call.StateCreating {
		t.Fatalf("it should be a newly created call, got %s", c.State)
	}
}

// Inviting again after a decline during "nobody joined": inviteDeadlineAt is capped at the overall deadline, the same as in the first round;
// invitedAt tells the rounds apart: it differs between the two rounds and matches the one in the active snapshot.
func TestGroupReinviteNewInvitedAt(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	incoming := func() map[string]any {
		ds := f.sink.byCmd(CmdIncoming)
		for i := len(ds) - 1; i >= 0; i-- {
			if sameSet(ds[i].Targets, []string{m1}) {
				return ds[i].Event.Data
			}
		}
		t.Fatal("m1 did not receive the incoming call")
		return nil
	}
	first := incoming()
	if _, bizErr := f.svc.EndCall(ctx, Actor{m1, "d-m1"}, callID); bizErr != nil {
		t.Fatalf("decline: %+v", bizErr)
	}
	f.clock.Advance(3 * time.Second)
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m1}); bizErr != nil {
		t.Fatalf("invite again: %+v", bizErr)
	}
	second := incoming()
	if second["inviteDeadlineAt"] != first["inviteDeadlineAt"] {
		t.Fatalf("an additional invitation during nobody-joined is capped at the overall deadline and should equal the first round: %v vs %v", first["inviteDeadlineAt"], second["inviteDeadlineAt"])
	}
	if first["invitedAt"] == nil || second["invitedAt"] == first["invitedAt"] {
		t.Fatalf("invitedAt of both rounds must exist and differ: %v vs %v", first["invitedAt"], second["invitedAt"])
	}
	snap, bizErr := f.svc.ActiveCalls(ctx, Actor{m1, "d1"})
	if bizErr != nil {
		t.Fatalf("active: %+v", bizErr)
	}
	items := snap.Data["calls"].([]map[string]any)
	if len(items) != 1 || items[0]["invitedAt"] != second["invitedAt"] {
		t.Fatalf("the invitedAt of the active snapshot should match this round's incoming call: %+v vs %v", items, second["invitedAt"])
	}
}

// When inviting, in the room + valid invitations + newly added this time exceeding the limit (GroupMax=4) -> the whole request is refused and no invitation row is written;
// ringing people also take a place.
func TestGroupInviteChecksLimit(t *testing.T) {
	owner, m1, m2, m3, m4 := randHex(t), randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3, m4}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")
	for _, m := range []string{m1, m2} {
		if _, bizErr := f.svc.AcceptCall(ctx, Actor{m, "d"}, callID); bizErr != nil {
			t.Fatalf("accept: %+v", bizErr)
		}
		f.joinedFact(t, callID, m, "s-"+m[:8])
	}

	_, bizErr = f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m3, m4})
	if bizErr == nil || bizErr.Code != xerror.CodeParticipantLimitReached || bizErr.CallID != callID {
		t.Fatalf("with 3 people in the room, inviting 2 more should be refused as a whole, got %+v", bizErr)
	}
	if invs, _ := f.svc.InviteRepo.ListValid(ctx, nil, callID, f.clock.Now()); len(invs) != 0 {
		t.Fatalf("no invitation row may be written on refusal, got %+v", invs)
	}
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m3}); bizErr != nil {
		t.Fatalf("inviting until full should succeed: %+v", bizErr)
	}
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m4}); bizErr == nil || bizErr.Code != xerror.CodeParticipantLimitReached {
		t.Fatalf("ringing people also take a place, inviting again should be refused, got %+v", bizErr)
	}
}

// The initiator (in the room) is pinned first, the others are ordered: in the room -> on the way in -> calling, and within a group by pubkey.
func TestSortMembersByStatus(t *testing.T) {
	ms := []map[string]any{
		{"userPubkey": "a", "status": memberRinging},
		{"userPubkey": "b", "status": memberInRoom},
		{"userPubkey": "c", "status": memberJoining},
		{"userPubkey": "z", "status": memberInRoom},
		{"userPubkey": "d", "status": memberInRoom},
	}
	sortMembers(ms, "z")
	var got string
	for _, m := range ms {
		got += m["userPubkey"].(string)
	}
	if got != "zbdca" {
		t.Fatalf("want zbdca, got %s", got)
	}
}

// Version fence: events of the same call sent to the same person must have strictly increasing versions in delivery order, otherwise the later one is dropped as a duplicate.
// Covers the paths where one batch sends both an incoming call / stop-ringing and a banner: activation, accepting while ringing, re-invitation, decline.
func TestGroupEventsFenceOrderPerRecipient(t *testing.T) {
	owner, m1, m2, m3 := randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID); bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m3}); bizErr != nil {
		t.Fatalf("invite: %+v", bizErr)
	}
	if _, bizErr := f.svc.EndCall(ctx, Actor{m2, "d2"}, callID); bizErr != nil {
		t.Fatalf("decline: %+v", bizErr)
	}

	last := map[string]int64{}
	for _, d := range f.sink.items {
		if d.Event.Cmd != CmdIncoming && d.Event.Cmd != CmdEnd && d.Event.Cmd != CmdGroupBanner {
			continue
		}
		for _, u := range d.Targets {
			if v := d.Event.StateVersion; v <= last[u] {
				t.Fatalf("%s received %s v%d, not greater than the earlier v%d", u[:8], d.Event.Cmd, v, last[u])
			}
			last[u] = d.Event.StateVersion
		}
	}
}

// joined-hint: the snapshot confirms the caller is in the room -> transition to RINGING early (before the webhook).
func TestJoinedHintPromotes(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)

	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{RoomExists: true, Participants: []mediaprovider.Participant{
		{UserID: caller, Session: "s1", JoinedAt: f.clock.Now()},
	}}
	f.prov.mu.Unlock()

	r, bizErr := f.svc.JoinedHint(ctx, Actor{caller, "dc"}, callID)
	if bizErr != nil {
		t.Fatalf("hint: %+v", bizErr)
	}
	if r.Data["state"] != call.StateRinging {
		t.Fatalf("hint must promote to RINGING, got %+v", r.Data)
	}
	if len(f.sink.byCmd(CmdIncoming)) != 1 {
		t.Fatal("hint promotion must send incoming event")
	}

	// The webhook arrives afterwards -> the state condition is not met and it automatically becomes a no-op (no second ringing).
	f.joinedFact(t, callID, caller, "s1")
	if len(f.sink.byCmd(CmdIncoming)) != 1 {
		t.Fatal("late webhook must not re-ring")
	}
}

// members[] ordering contract: when the initiator is **still in the room** they are always first and the others are in ascending order of pubkey;
// when the initiator has left (not in the list, or back in the list only as an invitee who is ringing) they are not pinned
// and the whole list is in ascending order of pubkey.
func TestGroupMembersCallerFirst(t *testing.T) {
	caller := "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff" // the largest in lexicographic order, so the sort cannot rely on luck
	m1 := "1111111111111111111111111111111111111111111111111111111111111111"
	m2 := "2222222222222222222222222222222222222222222222222222222222222222"
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {caller, m1, m2}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "do"}, ChatTypeGroup, group, false, []string{m1, m2})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, m1, "s-m1")
	f.joinedFact(t, callID, caller, "s-caller")
	f.joinedFact(t, callID, m2, "s-m2")

	members, err := f.svc.groupMembers(ctx, nil, f.call(t, callID), f.clock.Now().UnixMilli())
	if err != nil || len(members) != 3 {
		t.Fatalf("want 3 members, got %d: %v", len(members), members)
	}
	if got := members[0]["userPubkey"]; got != caller {
		t.Fatalf("the initiator must be first, got %v", got)
	}
	if members[1]["userPubkey"] != m1 || members[2]["userPubkey"] != m2 {
		t.Fatalf("the other members should be in ascending order of pubkey: %v", members)
	}

	// The initiator is invited again after leaving the room: returns to the list as already_ringing and is no longer pinned.
	f.leftFact(t, callID, caller, "s-caller")
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{m1, "d1"}, callID, []string{caller}); bizErr != nil {
		t.Fatalf("re-invite caller: %+v", bizErr)
	}
	members, err = f.svc.groupMembers(ctx, nil, f.call(t, callID), f.clock.Now().UnixMilli())
	if err != nil || len(members) != 3 {
		t.Fatalf("want 3 members after re-invite, got %d: %v", len(members), members)
	}
	if members[0]["userPubkey"] != m1 || members[1]["userPubkey"] != m2 || members[2]["userPubkey"] != caller {
		t.Fatalf("an initiator who left is not pinned and the whole list is in ascending order of pubkey: %v", members)
	}
	if members[2]["status"] != memberRinging {
		t.Fatalf("the initiator after a re-invitation should be ringing: %v", members[2])
	}
}

// Empty-room definition: in the room <= 1 and no valid invitation means an empty room.
// "Initiator alone + invitations expiring naturally" has no synchronous entry and is caught by the 30s reconciliation into the grace period;
// a new invitation sent during the grace period extends the life back to ACTIVE; if still alone when the grace period ends -> the whole call ENDED (empty_timeout).
// The precondition is that someone has been in the room: a call that nobody ever joined ends by the overall "nobody joined" timer (TestGroupNoJoinTimeout).
func TestLonelyGroupGraceLifecycle(t *testing.T) {
	owner, m1, m2, m3 := randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")
	f.joinedFact(t, callID, m3, "s-m3") // someone has been in the room -> cancel the overall "nobody joined" timer
	f.leftFact(t, callID, m3, "s-m3")

	// The snapshot always has only the initiator in the room: reconciliation must not synthesize a left for them.
	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists:   true,
		Participants: []mediaprovider.Participant{{UserID: owner[:36], Session: "s-owner"}},
	}
	f.prov.mu.Unlock()

	// While the invitations are valid it is not an empty room.
	f.svc.reconcileOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("it must not enter the grace period while the invitations are valid, got %s", c.State)
	}

	// The ringing window (refreshed to 45s at activation) expires naturally -> reconciliation judges an empty room and enters the grace period.
	f.clock.Advance(50 * time.Second)
	f.svc.reconcileOnce(ctx)
	c := f.call(t, callID)
	if c.State != call.StateEmptyGrace || c.GraceDeadlineAt == 0 {
		t.Fatalf("after the invitations expire the lone initiator should enter the grace period, got %s grace=%d", c.State, c.GraceDeadlineAt)
	}

	// A new invitation sent during the grace period -> extends life back to ACTIVE and clears the grace period.
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m2}); bizErr != nil {
		t.Fatalf("invite during grace: %+v", bizErr)
	}
	c = f.call(t, callID)
	if c.State != call.StateActive || c.GraceDeadlineAt != 0 {
		t.Fatalf("an invitation sent during the grace period should extend life back to ACTIVE, got %s grace=%d", c.State, c.GraceDeadlineAt)
	}

	// The new invitation also expires -> enters the grace period again -> at its end the snapshot still has only 1 person and no invitation -> the whole call ENDED.
	f.clock.Advance(50 * time.Second)
	f.svc.reconcileOnce(ctx)
	c = f.call(t, callID)
	if c.State != call.StateEmptyGrace {
		t.Fatalf("when the invitation expires again it should enter the grace period again, got %s", c.State)
	}
	f.clock.Advance(61 * time.Second)
	f.svc.expireGrace(ctx, callID)
	c = f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonEmptyTimeout {
		t.Fatalf("being alone until the end of the grace period should give ENDED (empty_timeout), got %s(%s)", c.State, c.EndReason)
	}
}

// The overall "nobody joined" timer: nobody other than the initiator joins the room within 45s of activation -> the whole call
// ENDED (timeout); an additional invitation does not reset the timer and its ringing is capped at the same moment; someone joining the room cancels the timer.
func TestGroupNoJoinTimeout(t *testing.T) {
	t.Run("an additional invitation does not extend it, the whole call ends at the deadline", func(t *testing.T) {
		owner, m1, m2 := randHex(t), randHex(t), randHex(t)
		group := randHex(t)
		f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
		ctx := apicontext.New()
		callID := activeGroupWithRinging(t, f, group, owner, m1)
		total := f.call(t, callID).RingDeadlineAt
		if total != f.clock.Now().Add(f.svc.timers.Ring).UnixMilli() {
			t.Fatalf("the overall deadline should be activation + 45s, got %d", total)
		}

		f.clock.Advance(30 * time.Second)
		if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m2}); bizErr != nil {
			t.Fatalf("invite: %+v", bizErr)
		}
		if inv, err := f.svc.InviteRepo.Get(ctx, nil, callID, m2); err != nil || inv.DeadlineAt != total {
			t.Fatalf("the ringing of the additional invitation should be capped at the overall deadline %d, got %+v %v", total, inv, err)
		}

		f.clock.Advance(16 * time.Second) // 46s after activation
		f.svc.scanOnce(ctx)
		c := f.call(t, callID)
		if c.State != call.StateEnded || c.EndReason != call.ReasonTimeout {
			t.Fatalf("nobody joining should give ENDED (timeout) at the deadline, got %s(%s)", c.State, c.EndReason)
		}
		var ends, missed []string
		for _, d := range f.sink.byCmd(CmdEnd) {
			if d.Event.Data["callId"] == callID {
				ends = append(ends, d.Targets...)
				for _, target := range d.Targets {
					wantKey := ""
					if target == owner {
						wantKey = "call_timeout_retry_tip"
					}
					if d.Event.EndReasonKey != wantKey {
						t.Fatalf("the end notice goes to the initiator only: target=%s want=%q got=%q", target, wantKey, d.Event.EndReasonKey)
					}
				}
			}
		}
		for _, d := range f.sink.byCmd(CmdMissed) {
			if d.Event.Data["callId"] == callID {
				missed = append(missed, d.Targets...)
			}
		}
		if len(ends) != 3 || !sameSet(ends, []string{owner, m1, m2}) {
			t.Fatalf("call.end should go to the whole group, got %v", ends)
		}
		if !sameSet(missed, []string{m1, m2}) {
			t.Fatalf("each invitee who is still ringing should receive one missed-call notice, got %v", missed)
		}
	})

	t.Run("the overall deadline has passed but the scan has not caught up: no more invitations", func(t *testing.T) {
		owner, m1, m2 := randHex(t), randHex(t), randHex(t)
		group := randHex(t)
		f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
		ctx := apicontext.New()
		callID := activeGroupWithRinging(t, f, group, owner, m1)
		f.clock.Advance(46 * time.Second)
		if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m2}); bizErr == nil || bizErr.Code != xerror.CodeCallStateInvalid {
			t.Fatalf("an invitation after the overall deadline should be refused, got %+v", bizErr)
		}
	})

	t.Run("someone joining the room cancels the timer", func(t *testing.T) {
		owner, m1 := randHex(t), randHex(t)
		group := randHex(t)
		f := newFixture(t, map[string][]string{group: {owner, m1}})
		ctx := apicontext.New()
		callID := activeGroupWithRinging(t, f, group, owner, m1)
		f.clock.Advance(10 * time.Second)
		f.joinedFact(t, callID, m1, "s-m1")
		if c := f.call(t, callID); c.RingDeadlineAt != 0 {
			t.Fatalf("someone joining the room should clear the overall deadline, got %d", c.RingDeadlineAt)
		}
		f.clock.Advance(40 * time.Second)
		f.svc.scanOnce(ctx)
		if c := f.call(t, callID); c.State != call.StateActive {
			t.Fatalf("someone has been in the room, so it must not end at the deadline, got %s(%s)", c.State, c.EndReason)
		}
	})

	t.Run("nobody to invite (e.g. everyone is busy) also ends by the overall timer without waiting for the 60s grace period", func(t *testing.T) {
		owner, m1 := randHex(t), randHex(t)
		group := randHex(t)
		f := newFixture(t, map[string][]string{group: {owner, m1}})
		ctx := apicontext.New()
		callID := activeGroupWithRinging(t, f, group, owner)
		f.clock.Advance(46 * time.Second)
		f.svc.scanOnce(ctx)
		if c := f.call(t, callID); c.State != call.StateEnded || c.EndReason != call.ReasonTimeout {
			t.Fatalf("it should end by the overall timer at 45s, got %s(%s)", c.State, c.EndReason)
		}
	})
}

// When the grace period ends and the snapshot has >= 2 legitimate members -> revive back to ACTIVE (the revival threshold is the dual of the empty-room definition:
// one person alone does not lift the grace period).
func TestGraceExpiryRevivesWithTwoMembers(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, nil)
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")

	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists:   true,
		Participants: []mediaprovider.Participant{{UserID: owner[:36], Session: "s-owner"}},
	}
	f.prov.mu.Unlock()

	// A call alone without invitees: reconciliation judges an empty room and enters the grace period.
	f.svc.reconcileOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateEmptyGrace {
		t.Fatalf("being alone without invitations should enter the grace period, got %s", c.State)
	}

	// Before the end of the grace period m1 joins the room through the banner (only the snapshot is updated, simulating a late webhook): the final judgement sees 2 people and revives.
	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists: true,
		Participants: []mediaprovider.Participant{
			{UserID: owner[:36], Session: "s-owner"}, {UserID: m1[:36], Session: "s-m1"},
		},
	}
	f.prov.mu.Unlock()
	f.clock.Advance(61 * time.Second)
	f.svc.expireGrace(ctx, callID)
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("the final judgement seeing 2 people should revive back to ACTIVE, got %s(%s)", c.State, c.EndReason)
	}
}

// Busy members are not invited this time ("join failed / cannot join for now"): they are not in members[],
// get no invitation row, receive no EV-001 and receive only one EV-007; the inviter takes the list from busyMembers to choose the text.
// They are still outside the call and therefore still receive the banner: after hanging up the other call they can join from the banner ("for now").
func TestGroupBusyMemberExcludedFromInvite(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group, group2 := randHex(t), randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}, group2: {m2}})
	ctx := apicontext.New()

	// m2 first joins another group call -> busy.
	res2, bizErr := f.svc.CreateCall(ctx, Actor{m2, "d2"}, ChatTypeGroup, group2, false, nil)
	if bizErr != nil {
		t.Fatalf("other call create: %+v", bizErr)
	}
	f.joinedFact(t, res2.Data["callId"].(string), m2, "s-other")

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, nil)
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")

	ir, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m1, m2})
	if bizErr != nil {
		t.Fatalf("invite: %+v", bizErr)
	}
	members, ok := ir.Data["members"].([]map[string]any)
	if !ok || len(members) != 2 {
		t.Fatalf("a busy person is not someone in the call, members should contain only the two in the room + ringing, got %#v", ir.Data["members"])
	}
	if !hasMember(Event{Data: map[string]any{"members": members}}, owner, memberInRoom) ||
		!hasMember(Event{Data: map[string]any{"members": members}}, m1, memberRinging) {
		t.Fatalf("members should be owner in the room + m1 ringing, got %#v", members)
	}
	if !sameSet(ir.Data["busyMembers"].([]string), []string{m2}) {
		t.Fatalf("the busy list should go to the inviter through busyMembers, got %#v", ir.Data["busyMembers"])
	}

	// No invitation row was written -> no ringing.
	invs, err := f.svc.InviteRepo.ListValid(ctx, nil, callID, f.clock.Now())
	if err != nil {
		t.Fatalf("list invites: %v", err)
	}
	for _, inv := range invs {
		if inv.InviteePubkey == m2 {
			t.Fatal("a busy member must not get an invitation row")
		}
	}
	for _, d := range f.sink.byCmd(CmdIncoming) {
		if sameSet(d.Targets, []string{m2}) {
			t.Fatal("a busy member must not receive EV-001")
		}
	}

	// The notice comes after the group call record "created": created has not been sent yet, so it is parked first.
	if n := len(f.sink.byCmd(CmdToast)); n != 0 {
		t.Fatalf("the busy notice must not be pushed before created is sent, got %d", n)
	}
	publishCreated(t, f, callID)
	toasts := toastsOf(f, callID)
	if len(toasts) != 1 || !sameSet(toasts[0].Targets, []string{m2}) {
		t.Fatalf("the busy member should receive exactly one EV-007, got %+v", toasts)
	}
	if toasts[0].Event.Data["toastKey"] != ToastGroupInviteBusy {
		t.Fatalf("group busy uses the group key, got %v", toasts[0].Event.Data["toastKey"])
	}
	params := toasts[0].Event.Data["params"].(map[string]any)
	if params["inviterPubkey"] != owner || params["groupId"] != group || params["isVideo"] != false {
		t.Fatalf("the text needs three placeholders: initiator / group / voice-or-video, got %+v", params)
	}

	// The banner goes to all group members, and the busy person is of course among them.
	banners := f.sink.byCmd(CmdGroupBanner)
	if len(banners) == 0 || !sameSet(banners[len(banners)-1].Targets, []string{owner, m1, m2}) {
		t.Fatalf("the banner should go to all group members, got %+v", banners)
	}
}

// publishCreated runs the worker until the group call record "created" of this call is sent. The tests share one database and Claim covers the whole table,
// so one round does not necessarily reach this call; also sending tasks left by other test cases is harmless (the cases run serially), and assertions filter by callId.
func publishCreated(t *testing.T, f *fixture, callID string) {
	t.Helper()
	ctx := apicontext.New()
	for range 100 {
		done, err := f.svc.NostrTaskRepo.Done(ctx, nil, callID, call.RecordCreated)
		if err != nil {
			t.Fatalf("created done: %v", err)
		}
		if done {
			return
		}
		f.svc.runNostrPublishes(ctx)
	}
	t.Fatalf("created was not sent: %s", callID)
}

// toastsOf: the EV-007 of this call.
func toastsOf(f *fixture, callID string) []Delivery {
	var out []Delivery
	for _, d := range f.sink.byCmd(CmdToast) {
		if d.Event.CallID == callID {
			out = append(out, d)
		}
	}
	return out
}

// sinkNostr also records the publishing of call records into the sink, so that tests can check its order relative to events.
type sinkNostr struct{ sink *captureSink }

func (n sinkNostr) PublishCallRecord(_ *apicontext.ApiContext, c *call.Call, kind call.RecordKind, _ int64, _ []string) error {
	n.sink.Deliver(nil, Delivery{Targets: []string{"relay"}, Event: Event{Cmd: "nostr." + string(kind), CallID: c.CallID}})
	return nil
}

// The "did not join this group call" notice always comes after the group call record "created": re-invitations made at call creation and before created is sent
// are all parked first and pushed by the worker that publishes created; re-invitations after created was sent are pushed directly.
func TestGroupBusyToastAfterCreatedRecord(t *testing.T) {
	owner, m1, m2, m3, m4 := randHex(t), randHex(t), randHex(t), randHex(t), randHex(t)
	group, other := randHex(t), randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3, m4}, other: {m2, m3, m4}})
	f.svc.nostr = sinkNostr{f.sink}
	ctx := apicontext.New()

	// m2 / m3 / m4 are in another group call -> busy.
	res, bizErr := f.svc.CreateCall(ctx, Actor{m2, "d2"}, ChatTypeGroup, other, false, nil)
	if bizErr != nil {
		t.Fatalf("other call create: %+v", bizErr)
	}
	for _, m := range []string{m2, m3, m4} {
		f.joinedFact(t, res.Data["callId"].(string), m, "s-"+m[:8])
	}

	res, bizErr = f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m3}); bizErr != nil {
		t.Fatalf("invite before created: %+v", bizErr)
	}
	if n := len(f.sink.byCmd(CmdToast)); n != 0 {
		t.Fatalf("the busy notice must not be pushed before created is sent, got %d", n)
	}

	publishCreated(t, f, callID)
	createdAt, toastAt := -1, -1
	for i, d := range f.sink.items {
		if d.Event.CallID != callID {
			continue
		}
		switch d.Event.Cmd {
		case "nostr." + string(call.RecordCreated):
			createdAt = i
		case CmdToast:
			toastAt = i
			if !sameSet(d.Targets, []string{m2, m3}) {
				t.Fatalf("the busy people of call creation and of the early re-invitation should receive the notice together, got %v", d.Targets)
			}
		}
	}
	if createdAt < 0 || toastAt < createdAt {
		t.Fatalf("the notice should come after created, created=%d toast=%d", createdAt, toastAt)
	}

	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m4}); bizErr != nil {
		t.Fatalf("invite after created: %+v", bizErr)
	}
	if toasts := toastsOf(f, callID); len(toasts) != 2 || !sameSet(toasts[1].Targets, []string{m4}) {
		t.Fatalf("a re-invitation after created was sent pushes the notice directly, got %+v", toasts)
	}
}

// When everyone is busy the call is still created (a failed start with error 8614 is retired):
// the call is created normally, busyMembers lists all invitees and each receives one EV-007, and the initiator waits alone.
func TestCreateGroupWithAllInviteesBusy(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group, other := randHex(t), randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}, other: {m1, m2}})
	ctx := apicontext.New()

	// m1 / m2 both first join another group call -> everyone is busy.
	res, bizErr := f.svc.CreateCall(ctx, Actor{m1, "d1"}, ChatTypeGroup, other, false, nil)
	if bizErr != nil {
		t.Fatalf("other call create: %+v", bizErr)
	}
	otherID := res.Data["callId"].(string)
	f.joinedFact(t, otherID, m1, "s-m1")
	f.joinedFact(t, otherID, m2, "s-m2")

	res, bizErr = f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2})
	if bizErr != nil {
		t.Fatalf("when everyone is busy the call should still be created, got %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	if !sameSet(res.Data["busyMembers"].([]string), []string{m1, m2}) {
		t.Fatalf("busyMembers should list all invitees, got %#v", res.Data["busyMembers"])
	}
	if _, ok := res.Data["members"].([]map[string]any); !ok {
		t.Fatalf("the response still carries members (initiator joining), got %#v", res.Data["members"])
	}
	if invs, _ := f.svc.InviteRepo.ListValid(ctx, nil, callID, f.clock.Now()); len(invs) != 0 {
		t.Fatalf("busy people get no invitation row, got %+v", invs)
	}
	// The initiator joins the room -> ACTIVE; alone with no valid invitation, it then converges through the empty-room grace period, and it is not a failed start.
	f.joinedFact(t, callID, owner, "s-owner")
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("the initiator joining the room should activate it, got %s", c.State)
	}
	// The notice is pushed only after the group call record "created" has been sent.
	publishCreated(t, f, callID)
	toasts := toastsOf(f, callID)
	if len(toasts) != 1 || !sameSet(toasts[0].Targets, []string{m1, m2}) {
		t.Fatalf("both busy people should receive EV-007, got %+v", toasts)
	}

	// Partly busy is also created as usual, and the list contains only the busy people.
	m3 := randHex(t)
	group2 := randHex(t)
	f.conv.members[group2] = []string{owner, m1, m3}
	if _, bizErr := f.svc.EndCall(ctx, Actor{owner, "do"}, callID); bizErr != nil {
		t.Fatalf("owner /end: %+v", bizErr)
	}
	f.leftFact(t, callID, owner, "s-owner") // the owner leaves the room, which is required before starting again (in the room means busy)
	res, bizErr = f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group2, false, []string{m1, m3})
	if bizErr != nil {
		t.Fatalf("partly busy should create the call as usual: %+v", bizErr)
	}
	if !sameSet(res.Data["busyMembers"].([]string), []string{m1}) {
		t.Fatalf("the busy list should contain only m1, got %#v", res.Data["busyMembers"])
	}
}

// The group create / reuse response carries members together with the credentials: for a new call it is the initiator (joining, always
// first) + this request's invitee list (ringing), and on reuse it reflects "who is in the room / who is ringing".
func TestCreateGroupResponseCarriesMembers(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	members, ok := res.Data["members"].([]map[string]any)
	if !ok || len(members) != 2 {
		t.Fatalf("the response of a new call should contain the initiator + the invitee list, got %#v", res.Data["members"])
	}
	if members[0]["userPubkey"] != owner || members[0]["status"] != memberJoining {
		t.Fatalf("the initiator should be first as joining: %v", members)
	}
	if members[1]["userPubkey"] != m1 || members[1]["status"] != memberRinging {
		t.Fatalf("invitees should be ringing: %v", members)
	}
	callID := res.Data["callId"].(string)
	if ring := res.Data["ringDeadlineAt"]; ring == nil ||
		ring.(int64) != f.call(t, callID).FirstJoinDeadlineAt+f.svc.timers.Ring.Milliseconds()+15000 {
		t.Fatalf("the ringDeadlineAt of the group start response should be first-join deadline + Ring + 15s, got ring=%v", ring)
	}

	f.joinedFact(t, callID, owner, "s-owner")

	res2, bizErr := f.svc.CreateCall(ctx, Actor{m1, "d1"}, ChatTypeGroup, group, false, nil)
	if bizErr != nil {
		t.Fatalf("group reuse: %+v", bizErr)
	}
	if res2.Data["callId"] != callID {
		t.Fatalf("the existing call %s should be reused, got %v", callID, res2.Data["callId"])
	}
	members2, ok := res2.Data["members"].([]map[string]any)
	if !ok || len(members2) != 2 {
		t.Fatalf("the reuse response should contain the members in the room + ringing, got %#v", res2.Data["members"])
	}
	if members2[0]["userPubkey"] != owner || members2[0]["status"] != memberInRoom {
		t.Fatalf("the initiator is in the room and first: %v", members2)
	}
	if members2[1]["userPubkey"] != m1 || members2[1]["status"] != memberRinging {
		t.Fatalf("invitees are still ringing: %v", members2)
	}
}

// The banner is resent as the room members change (EV-005): joining, leaving, and people newly ringing during the call all rewrite
// members[], and a banner sent only once would leave the list seen by group members on the first frame forever.
// The recipients are always **all group members**, not filtered by "whether in the call".
func TestGroupBannerRefreshOnMemberChange(t *testing.T) {
	owner, m1, m2, m3 := randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)

	// Activation: the banner goes to all group members (including the owner in the room and the ringing m1).
	f.joinedFact(t, callID, owner, "s-owner")
	banners := f.sink.byCmd(CmdGroupBanner)
	if len(banners) != 1 {
		t.Fatalf("want 1 banner on activate, got %d", len(banners))
	}
	if !sameSet(banners[0].Targets, []string{owner, m1, m2, m3}) {
		t.Fatalf("the banner goes to all group members, got %v", banners[0].Targets)
	}

	// m1 actually joins the room: the list changes from "ringing" to "in the room" -> the banner is resent and the version must increase.
	f.joinedFact(t, callID, m1, "s-m1")
	banners = f.sink.byCmd(CmdGroupBanner)
	if len(banners) != 2 {
		t.Fatalf("the banner should be resent after joining the room, got %d", len(banners))
	}
	if banners[1].Event.StateVersion <= banners[0].Event.StateVersion {
		t.Fatalf("the resent banner must carry a greater version (the fence drops equal versions): %d -> %d",
			banners[0].Event.StateVersion, banners[1].Event.StateVersion)
	}
	for _, m := range banners[1].Event.Data["members"].([]map[string]any) {
		if m["status"] != memberInRoom {
			t.Fatalf("both are in the room, got %v", banners[1].Event.Data["members"])
		}
	}

	// Inviting m2 during the call: the newly ringing person also rewrites the list -> the banner is still sent to the whole group.
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m2}); bizErr != nil {
		t.Fatalf("invite: %+v", bizErr)
	}
	banners = f.sink.byCmd(CmdGroupBanner)
	if len(banners) != 3 {
		t.Fatalf("the banner should be resent after a newly ringing member, got %d", len(banners))
	}
	if !sameSet(banners[2].Targets, []string{owner, m1, m2, m3}) {
		t.Fatalf("the banner recipients do not change with the invitation, got %v", banners[2].Targets)
	}
	if !hasMember(banners[2].Event, m2, memberRinging) {
		t.Fatalf("the banner list should contain the ringing m2: %v", banners[2].Event.Data["members"])
	}

	// m1 leaves the room: one person fewer on the list -> resent again (the owner is still in the room and the invitation of m2 is valid, so it does not enter the grace period).
	f.leftFact(t, callID, m1, "s-m1")
	banners = f.sink.byCmd(CmdGroupBanner)
	if len(banners) != 4 {
		t.Fatalf("the banner should be resent after leaving the room, got %d", len(banners))
	}
	for _, m := range banners[3].Event.Data["members"].([]map[string]any) {
		if m["userPubkey"] == m1 {
			t.Fatalf("a member who left must not still be in the list: %v", banners[3].Event.Data["members"])
		}
	}
}

func sameSet(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	set := map[string]bool{}
	for _, g := range got {
		set[g] = true
	}
	for _, w := range want {
		if !set[w] {
			return false
		}
	}
	return true
}

func hasMember(ev Event, pubkey, status string) bool {
	for _, m := range ev.Data["members"].([]map[string]any) {
		if m["userPubkey"] == pubkey && m["status"] == status {
			return true
		}
	}
	return false
}

// The callee is busy: the call fails on the spot, and **a trace must be left in both conversations**:
// a MISSED/busy call row is written and put in the Nostr publish queue, from which the client renders
// "the other party is busy" / "busy, unanswered". The callee also gets an immediate EV-007 notice.
func TestCalleeBusyRecordAndToast(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a, b, c, d := randHex(t), randHex(t), randHex(t), randHex(t)

	if _, bizErr := f.svc.CreateCall(ctx, Actor{a, "da"}, ChatTypeDM, b, false, nil); bizErr != nil {
		t.Fatalf("first create: %+v", bizErr)
	}
	_, bizErr := f.svc.CreateCall(ctx, Actor{c, "dc"}, ChatTypeDM, b, true, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCalleeBusy {
		t.Fatalf("want CALLEE_BUSY, got %+v", bizErr)
	}
	// The data carries this busy unanswered call, not the call the callee is in (otherwise the caller could observe the start and end of the other party's calls
	// by polling with redials).
	busyID := bizErr.CallID
	if busyID == "" {
		t.Fatal("a busy failure must return the callId of this busy record")
	}
	rec := f.call(t, busyID)
	if rec.State != call.StateMissed || rec.EndReason != call.ReasonBusy {
		t.Fatalf("the busy record should be MISSED(busy), got %s(%s)", rec.State, rec.EndReason)
	}
	if rec.CallerPubkey != c || rec.CalleePubkey != b || !rec.IsVideo {
		t.Fatalf("the caller / callee or media type of the busy record is wrong: %+v", rec)
	}
	if !hasTask(t, f, "nostr", busyID) {
		t.Fatal("the busy record must be put in the Nostr publish queue, otherwise nothing would be left in either conversation")
	}
	// Born terminal: it takes no slot (otherwise the caller would be blocked by their own busy record) and creates no room.
	if _, err := f.svc.SlotRepo.CallIDOfUser(ctx, nil, c); err != repo.ErrNotFound {
		t.Fatal("the busy record must not occupy an active slot")
	}
	if rec.RoomURL != "" {
		t.Fatal("the busy record should have no room")
	}

	toasts := f.sink.byCmd(CmdToast)
	if len(toasts) != 1 || !sameSet(toasts[0].Targets, []string{b}) {
		t.Fatalf("there should be exactly one toast, sent to the busy callee, got %+v", toasts)
	}
	if toasts[0].Event.Data["toastKey"] != ToastCalleeVideoRequest {
		t.Fatalf("a video call uses the video key, got %v", toasts[0].Event.Data["toastKey"])
	}
	if toasts[0].Event.Data["callId"] != busyID {
		t.Fatalf("the toast must carry callId to be matched with the record that follows, got %v", toasts[0].Event.Data["callId"])
	}
	if p, _ := toasts[0].Event.Data["params"].(map[string]any); p["callerPubkey"] != c {
		t.Fatalf("the toast must say who called, got %+v", toasts[0].Event.Data["params"])
	}
	// A text-only event carries no state: the client must not feed it into the version fence.
	if _, ok := toasts[0].Event.Data["stateVersion"]; ok {
		t.Fatal("toast must not carry stateVersion")
	}

	if _, bizErr := f.svc.CreateCall(ctx, Actor{d, "dd"}, ChatTypeDM, b, false, nil); bizErr == nil ||
		bizErr.Code != xerror.CodeCalleeBusy {
		t.Fatalf("want CALLEE_BUSY, got %+v", bizErr)
	}
	toasts = f.sink.byCmd(CmdToast)
	if len(toasts) != 2 || toasts[1].Event.Data["toastKey"] != ToastCalleeVoiceRequest {
		t.Fatalf("a voice call uses the voice key, got %+v", toasts)
	}
}

// Cross-type busy ("in a call" makes no difference between private and group chats). The active slot only constrains 1v1,
// and when the callee is in a group call the slot is empty: without the session-level decision the phone would ring as usual for 45s and end as unanswered.
func TestCalleeBusyInGroupCall(t *testing.T) {
	owner, caller := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, nil)
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	f.joinedFact(t, res.Data["callId"].(string), owner, "s-owner")

	_, bizErr = f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, owner, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCalleeBusy {
		t.Fatalf("a callee in a group call is also busy, want CALLEE_BUSY, got %+v", bizErr)
	}
	if c := f.call(t, bizErr.CallID); c.EndReason != call.ReasonBusy {
		t.Fatalf("cross-type busy must also write a record, got %s(%s)", c.State, c.EndReason)
	}
}

// Mutual dial takes priority over busy: after the caller has joined the room (has a JOINED session) and the peer calls back, CALL_GLARE_LOST must be returned.
// If the busy pre-check ran before the slot conflict, this would degrade to CALLEE_BUSY, and the losing side would never again receive the
// signal "drop the outgoing-call UI, keep the incoming-call ringing".
func TestGlareBeatsBusy(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a, b := randHex(t), randHex(t)

	res, bizErr := f.svc.CreateCall(ctx, Actor{a, "da"}, ChatTypeDM, b, false, nil)
	if bizErr != nil {
		t.Fatalf("first create: %+v", bizErr)
	}
	f.joinedFact(t, res.Data["callId"].(string), a, "s-a")

	_, bizErr = f.svc.CreateCall(ctx, Actor{b, "db"}, ChatTypeDM, a, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCallGlareLost {
		t.Fatalf("want CALL_GLARE_LOST, got %+v", bizErr)
	}
}

// Call creation rate limit: a busy call writes a record and sends a Nostr event, and without a gate redialling could be used to flood.
func TestCreateRateLimited(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a := randHex(t)

	// From the 2nd time on it hits its own slot and gets CALLER_BUSY, but the rate limit is at the entry and still counts.
	for i := 0; i < createRateLimit; i++ {
		f.svc.CreateCall(ctx, Actor{a, "da"}, ChatTypeDM, randHex(t), false, nil)
	}
	_, bizErr := f.svc.CreateCall(ctx, Actor{a, "da"}, ChatTypeDM, randHex(t), false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCallRateLimited {
		t.Fatalf("want CALL_RATE_LIMITED, got %+v", bizErr)
	}
}
