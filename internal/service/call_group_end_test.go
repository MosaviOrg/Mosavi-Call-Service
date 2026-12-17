package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// noRoomDeleteQueued asserts that no room deletion task is enqueued: the direct consequence of the initiator's hang-up ending the call by mistake is
// one more task here, which deletes the provider room and kicks the others out of it.
func noRoomDeleteQueued(t *testing.T, f *fixture, callID string) {
	t.Helper()
	tasks, err := f.svc.RoomDeleteRepo.Claim(apicontext.New(), f.clock.Now().Add(time.Hour), taskLease, taskBatch)
	if err != nil {
		t.Fatalf("claim room delete tasks: %v", err)
	}
	for _, task := range tasks {
		if task.CallID == callID {
			t.Fatalf("no room deletion task should be enqueued: %+v", task)
		}
	}
}

// The initiator hangs up while two people are still in the room -> the call stays ACTIVE as usual, no EV-002 to the whole group, no room deletion.
// A group call is a meeting room bound to the group_id and the initiator has no privilege.
func TestCallerHangupKeepsGroupAlive(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1, m2)
	f.joinedFact(t, callID, m1, "s-m1")
	f.joinedFact(t, callID, m2, "s-m2")
	endsBefore := len(f.sink.byCmd(CmdEnd))

	if _, bizErr := f.svc.EndCall(ctx, Actor{owner, "do"}, callID); bizErr != nil {
		t.Fatalf("initiator /end: %+v", bizErr)
	}
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("the initiator hanging up must not end the call, got %s reason=%s", c.State, c.EndReason)
	}
	if got := len(f.sink.byCmd(CmdEnd)); got != endsBefore {
		t.Fatalf("the initiator hanging up must not send EV-002 to the whole group, got %d -> %d", endsBefore, got)
	}
	noRoomDeleteQueued(t, f, callID)

	// The real leave is confirmed by the webhook: after the initiator leaves two people remain -> still ACTIVE, and the list is refreshed without the initiator.
	f.leftFact(t, callID, owner, "s-owner")
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("two people remain after the initiator left, it should stay ACTIVE, got %s", c.State)
	}
	banners := f.sink.byCmd(CmdGroupBanner)
	raw, _ := json.Marshal(banners[len(banners)-1].Event.Data)
	if strings.Contains(string(raw), owner) {
		t.Fatalf("the initiator who left must not still be in the list: %s", raw)
	}
	noRoomDeleteQueued(t, f, callID)
}

// After the initiator hangs up only one person remains -> goes into the empty-room grace period and the whole call does not end; the remaining person is not kicked out.
func TestCallerHangupLeavesLastMemberInGrace(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	f.joinedFact(t, callID, m1, "s-m1")

	if _, bizErr := f.svc.EndCall(ctx, Actor{owner, "do"}, callID); bizErr != nil {
		t.Fatalf("initiator /end: %+v", bizErr)
	}
	f.leftFact(t, callID, owner, "s-owner")

	c := f.call(t, callID)
	if c.State != call.StateEmptyGrace {
		t.Fatalf("with one person left it should enter EMPTY_GRACE (someone can still join within 60s), got %s reason=%s", c.State, c.EndReason)
	}
	noRoomDeleteQueued(t, f, callID)
}

// The initiator /end during CREATING (nobody in the room yet) = cancel the room creation: the whole call ends, there is a room deletion task and no Nostr record.
// This is the only "whole call" right the initiator keeps: the call has never started and nobody else can be affected.
func TestCallerCancelsDuringCreating(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	if c := f.call(t, callID); c.State != call.StateCreating {
		t.Fatalf("precondition: should be CREATING, got %s", c.State)
	}

	if _, bizErr := f.svc.EndCall(ctx, Actor{owner, "do"}, callID); bizErr != nil {
		t.Fatalf("initiator /end during CREATING: %+v", bizErr)
	}
	c := f.call(t, callID)
	if !c.State.Terminal() {
		t.Fatalf("cancelling during CREATING should end the whole call, got %s", c.State)
	}
	tasks, err := f.svc.NostrTaskRepo.Claim(ctx, f.clock.Now().Add(time.Hour), taskLease, taskBatch)
	if err != nil {
		t.Fatalf("claim nostr tasks: %v", err)
	}
	for _, task := range tasks {
		if task.CallID == callID {
			t.Fatal("cancelling during CREATING is outside the publish window and must not write a Nostr task")
		}
	}
}

// Scenario: after a decline the initiator stays alone -> enters the grace period; the lone member then leaves the room
// -> 0 people and 0 invitations -> **immediately** ENDED (empty_timeout), without waiting for the grace period to run out, and the whole group receives EV-002,
// and the active snapshot no longer returns it. The criterion looks only at headcount and invitations: a network-switch drop is also a participant.left and also ends it immediately.
func TestLastMemberLeavingInGraceEndsImmediately(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	if _, bizErr := f.svc.EndCall(ctx, Actor{m1, "d-m1"}, callID); bizErr != nil {
		t.Fatalf("decline: %+v", bizErr)
	}
	if c := f.call(t, callID); c.State != call.StateEmptyGrace {
		t.Fatalf("precondition: after the decline the lone member should enter the grace period, got %s", c.State)
	}
	// Count only the EV-002 of **this call**: the sink is fixture-level, and scanOnce also picks up the expired calls left in the database by other tests,
	// whose events would also land in this sink.
	endsOf := func() []Delivery {
		var out []Delivery
		for _, d := range f.sink.byCmd(CmdEnd) {
			if d.Event.CallID == callID {
				out = append(out, d)
			}
		}
		return out
	}
	endsBefore := len(endsOf())

	f.leftFact(t, callID, owner, "s-owner") // the lone member leaves the room (hanging up or a network switch, both are this one fact)

	c := f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonEmptyTimeout {
		t.Fatalf("dropping to zero during the grace period should end immediately as ENDED(empty_timeout), got %s(%s)", c.State, c.EndReason)
	}
	ends := endsOf()
	if len(ends) != endsBefore+1 || !sameSet(ends[len(ends)-1].Targets, []string{owner, m1, m2}) {
		t.Fatalf("the end should send EV-002 to the whole group, got %+v", ends[endsBefore:])
	}
	// The active snapshot no longer returns this call for any group member.
	res, bizErr := f.svc.ActiveCalls(ctx, Actor{m2, "d-m2"})
	if bizErr != nil {
		t.Fatalf("active calls: %+v", bizErr)
	}
	if calls := res.Data["calls"].([]map[string]any); len(calls) != 0 {
		t.Fatalf("an ended call must not appear in the active snapshot: %+v", calls)
	}
	// The scan at the end of the grace period must not terminate it a second time (already terminal, the conditional update hits 0 rows).
	f.clock.Advance(61 * time.Second)
	f.svc.scanOnce(ctx)
	if got := len(endsOf()); got != endsBefore+1 {
		t.Fatalf("the end of the grace period must not send EV-002 for this call again, got %d -> %d", endsBefore+1, got)
	}
}

// Already in the grace period, but **a valid invitation still exists** when it drops to zero (a new invitation sent during the grace period first extends the life back to ACTIVE, so this
// case can only come from the race window "the invitation was sent just at the moment of reaching zero"): it must not end immediately, but wait for the invitee to join or for the end of the grace period.
func TestZeroInGraceWithValidInviteWaits(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	f.joinedFact(t, callID, m2, "s-m2") // owner + m2 in the room, m1 ringing
	f.leftFact(t, callID, owner, "s-owner")
	f.leftFact(t, callID, m2, "s-m2") // drops to zero, but the invitation of m1 is still valid

	if c := f.call(t, callID); c.State.Terminal() {
		t.Fatalf("it must not end immediately while a valid invitation exists, got %s(%s)", c.State, c.EndReason)
	}
}

// A group call has two record tasks: created is enqueued on first activation and ended on the terminal state;
// reviving from the grace period does not resend created; a call that dies during CREATING has neither (see TestCallerCancelsDuringCreating).
func TestGroupEnqueuesCreatedThenEnded(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	// Query the table directly instead of probing with Claim: Claim leases the task away (next_retry_at is pushed back) and a second probe would find nothing.
	var callID string
	kindsOf := func() []string {
		rows, err := f.db.QueryContext(ctx, "SELECT kind FROM call_nostr_publish_tasks WHERE call_ref=$1", callID)
		if err != nil {
			t.Fatalf("query tasks: %v", err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				t.Fatalf("scan: %v", err)
			}
			out = append(out, k)
		}
		return out
	}

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID = res.Data["callId"].(string)

	// During CREATING: no task.
	if got := kindsOf(); len(got) != 0 {
		t.Fatalf("there should be no record task during CREATING, got %v", got)
	}
	// First activation -> created.
	f.joinedFact(t, callID, owner, "s-owner")
	if got := kindsOf(); !sameSet(got, []string{string(call.RecordCreated)}) {
		t.Fatalf("after activation there should be exactly the created task, got %v", got)
	}
	// Alone -> grace period -> someone comes back and revives it: created is not resent. (m1 joins the room first and then the initiator leaves: if the initiator leaves before the first invitee
	// joins, the whole call ends, which is another rule, TestCallerLeavesBeforeFirstInviteeEndsCall.)
	f.joinedFact(t, callID, m1, "s-m1")
	f.leftFact(t, callID, owner, "s-owner")
	if c := f.call(t, callID); c.State != call.StateEmptyGrace {
		t.Fatalf("precondition: m1 alone without invitations should enter the grace period, got %s", c.State)
	}
	f.joinedFact(t, callID, owner, "s-owner-2")
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("joining the room within the grace period should revive it, got %s", c.State)
	}
	if got := kindsOf(); !sameSet(got, []string{string(call.RecordCreated)}) {
		t.Fatalf("reviving must not resend created, got %v", got)
	}
	// Terminal state -> ended, the two coexist with different keys.
	f.leftFact(t, callID, m1, "s-m1")
	f.leftFact(t, callID, owner, "s-owner-2")
	if c := f.call(t, callID); !c.State.Terminal() {
		t.Fatalf("dropping to zero should end the call, got %s", c.State)
	}
	if got := kindsOf(); !sameSet(got, []string{string(call.RecordCreated), string(call.RecordEnded)}) {
		t.Fatalf("after the terminal state there should be created + ended, got %v", got)
	}
}

// The initiator /end before the first invitee joins the room -> the whole call ENDED (caller_left): EV-002 to the whole group stops ringing and removes the banner,
// the room deletion is enqueued and Nostr ended is enqueued (created was already sent at activation). An invitee who accepted but has not joined the room also counts as "not in the room".
func TestCallerLeavesBeforeFirstInviteeEndsCall(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1, m2)
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID); bizErr != nil {
		t.Fatalf("m1 accept: %+v", bizErr)
	}
	endsBefore := len(f.sink.byCmd(CmdEnd))

	if _, bizErr := f.svc.EndCall(ctx, Actor{owner, "do"}, callID); bizErr != nil {
		t.Fatalf("initiator /end: %+v", bizErr)
	}
	c := f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonCallerLeft {
		t.Fatalf("the initiator leaving before the first invitee joins should end the whole call, got %s(%s)", c.State, c.EndReason)
	}
	ends := f.sink.byCmd(CmdEnd)
	if len(ends) != endsBefore+1 || !sameSet(ends[len(ends)-1].Targets, []string{owner, m1, m2}) ||
		fmt.Sprint(ends[len(ends)-1].Event.Data["state"]) != string(call.StateEnded) {
		t.Fatalf("one ENDED EV-002 should be sent to the whole group, got %+v", ends[endsBefore:])
	}
	if !hasTask(t, f, "room", callID) {
		t.Fatal("ending the whole call must enqueue a room deletion task")
	}
	if !hasTask(t, f, "nostr", callID) {
		t.Fatal("the end of an activated group call must enqueue a Nostr publish task")
	}
	// The initiator-left webhook and the late join of an invitee that arrive afterwards no longer change anything.
	f.leftFact(t, callID, owner, "s-owner")
	if c := f.call(t, callID); c.State != call.StateEnded || len(f.sink.byCmd(CmdEnd)) != endsBefore+1 {
		t.Fatalf("a webhook after the terminal state must not change the state or resend events, got %s ends=%d", c.State, len(f.sink.byCmd(CmdEnd)))
	}
}

// The initiator drops without calling /end (only participant.left) -> the whole call ends as well.
func TestCallerDropsBeforeFirstInviteeEndsCall(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	f.leftFact(t, callID, owner, "s-owner")
	c := f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonCallerLeft {
		t.Fatalf("the initiator dropping should also end the whole call, got %s(%s)", c.State, c.EndReason)
	}
	last := f.sink.byCmd(CmdEnd)
	if len(last) == 0 || !sameSet(last[len(last)-1].Targets, []string{owner, m1}) {
		t.Fatalf("the whole group should receive EV-002, got %+v", last)
	}
}

// Boundary: once an invitee has been in the room (even if they have left), the initiator leaving afterwards is no different from an ordinary member: the call does not end,
// and it stays ACTIVE if the remaining invitations are still valid. This is not a regression of the removed "initiator privilege".
func TestCallerLeaveAfterFirstInviteeJoinedKeepsCall(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1, m2)
	f.joinedFact(t, callID, m1, "s-m1")
	f.leftFact(t, callID, m1, "s-m1")

	if _, bizErr := f.svc.EndCall(ctx, Actor{owner, "do"}, callID); bizErr != nil {
		t.Fatalf("initiator /end: %+v", bizErr)
	}
	f.leftFact(t, callID, owner, "s-owner")
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("the first invitee has been in the room, so the initiator leaving must not end the whole call; m2 is still ringing so it should stay ACTIVE, got %s(%s)", c.State, c.EndReason)
	}
	noRoomDeleteQueued(t, f, callID)
}
