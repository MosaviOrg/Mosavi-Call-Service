package service

import (
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// Regression tests for abnormal scenarios.

func transitionReasons(t *testing.T, f *fixture, callID string) []string {
	t.Helper()
	rows, err := f.db.QueryContext(apicontext.New(),
		"SELECT COALESCE(reason, '') FROM call_state_transitions WHERE call_id=$1 ORDER BY state_version_after", callID)
	if err != nil {
		t.Fatalf("query transitions: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, r)
	}
	return out
}

// Redial: the caller process is killed while ringing and the same device redials the same callee -> the old call ends as cancelled by the caller (audit caller_redial),
// and a new call is created (CALLER_JOINING + a new callId); a redial from another device of the same account is still CALLER_BUSY and the old call is unaffected.
func TestSameDeviceRedialEndsOwnRingingCall(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dev1"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	oldID := res.Data["callId"].(string)
	f.joinedFact(t, oldID, caller, "s-old")
	if c := f.call(t, oldID); c.State != call.StateRinging {
		t.Fatalf("want RINGING, got %s", c.State)
	}

	// Redial from another device (same account): must not end the call of dev1.
	_, bizErr = f.svc.CreateCall(ctx, Actor{caller, "dev2"}, ChatTypeDM, callee, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCallerBusy || bizErr.CallID != oldID {
		t.Fatalf("other device must get CALLER_BUSY with old callId, got %+v", bizErr)
	}
	if c := f.call(t, oldID); c.State != call.StateRinging {
		t.Fatalf("other device redial must not touch the call, got %s", c.State)
	}

	// Redial from the same device: the old call is CANCELED (cancel) and the new call is created successfully.
	ends := len(f.sink.byCmd(CmdEnd))
	missed := len(f.sink.byCmd(CmdMissed))
	res2, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dev1"}, ChatTypeDM, callee, true, nil)
	if bizErr != nil {
		t.Fatalf("same-device redial must succeed, got %+v", bizErr)
	}
	newID := res2.Data["callId"].(string)
	if newID == oldID || res2.Data["state"] != call.StateCallerJoining || res2.Data["isVideo"] != true {
		t.Fatalf("want a fresh CALLER_JOINING call, got %+v", res2.Data)
	}
	old := f.call(t, oldID)
	if old.State != call.StateCanceled || old.EndReason != call.ReasonCancel {
		t.Fatalf("old call want CANCELED(cancel), got %s(%s)", old.State, old.EndReason)
	}
	rs := transitionReasons(t, f, oldID)
	if rs[len(rs)-1] != "caller_redial" {
		t.Fatalf("audit reason want caller_redial, got %v", rs)
	}
	// The callee stops the old ringing: call.end goes to both parties; no missed-call notice is sent (the caller is calling them again right away).
	if got := f.sink.byCmd(CmdEnd)[ends:]; len(got) != 1 || got[0].Event.CallID != oldID {
		t.Fatalf("want one call.end for the old call, got %+v", got)
	}
	if len(f.sink.byCmd(CmdMissed)) != missed {
		t.Fatal("redial must not send a missed-call notice")
	}
	// The record is published as usual (it reached RINGING) and the room deletion task is enqueued.
	if !hasTask(t, f, "nostr", oldID) || !hasTask(t, f, "room", oldID) {
		t.Fatal("old call must enqueue nostr record and room delete")
	}
	if got := nostrCallState(old); got != nostrStateCanceled {
		t.Fatalf("old call record want canceled, got %q", got)
	}
	// The new call occupies the slot.
	if id, err := f.svc.SlotRepo.CallIDOfUser(ctx, nil, caller); err != nil || id != newID {
		t.Fatalf("slot must belong to the new call, got %q %v", id, err)
	}
}

// Redial boundary: when the old call has already been answered (ANSWERED / CONNECTED) a redial from the same device does not end it and is still CALLER_BUSY.
func TestSameDeviceRedialDoesNotEndAnsweredCall(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dev1"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")
	if _, be := f.svc.AcceptCall(ctx, Actor{callee, "dc"}, callID); be != nil {
		t.Fatalf("accept: %+v", be)
	}
	_, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dev1"}, ChatTypeDM, callee, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCallerBusy {
		t.Fatalf("want CALLER_BUSY, got %+v", bizErr)
	}
	if c := f.call(t, callID); c.State != call.StateAnswered {
		t.Fatalf("answered call must stay, got %s", c.State)
	}
}

// Mutual dial: the losing side "has no slot" -> between the busy queries the peer's call happens to commit: the busy query matches exactly the call the peer placed to me,
// so 8613 (with the winning callId) must be returned instead of 8601, with no busy record written and no toast sent.
// Deleting the slot row simulates the race window "the peer had not committed at the slot check but had committed at the busy query".
func TestGlareInBusyRaceWindowYieldsGlareLost(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a, b := randHex(t), randHex(t)

	res, bizErr := f.svc.CreateCall(ctx, Actor{a, "da"}, ChatTypeDM, b, false, nil)
	if bizErr != nil {
		t.Fatalf("first create: %+v", bizErr)
	}
	winner := res.Data["callId"].(string)
	if err := f.svc.SlotRepo.DeleteByCall(ctx, nil, winner); err != nil {
		t.Fatalf("delete slots: %v", err)
	}
	toasts := len(f.sink.byCmd(CmdToast))

	_, bizErr = f.svc.CreateCall(ctx, Actor{b, "db"}, ChatTypeDM, a, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCallGlareLost {
		t.Fatalf("want CALL_GLARE_LOST(8613), got %+v", bizErr)
	}
	if bizErr.CallID != winner {
		t.Fatalf("data.callId must be the winning call %s, got %s", winner, bizErr.CallID)
	}
	if len(f.sink.byCmd(CmdToast)) != toasts {
		t.Fatal("glare must not send a busy toast")
	}
}

// No collateral damage: when the person really is in a call with a third party (not a mutual dial) the result is still 8601.
func TestActorBusyWithThirdPartyStillCallerBusy(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a, b, c := randHex(t), randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{c, "dc"}, ChatTypeDM, b, false, nil)
	id := res.Data["callId"].(string)
	if err := f.svc.SlotRepo.DeleteByCall(ctx, nil, id); err != nil {
		t.Fatalf("delete slots: %v", err)
	}
	_, bizErr := f.svc.CreateCall(ctx, Actor{b, "db"}, ChatTypeDM, a, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCallerBusy {
		t.Fatalf("want CALLER_BUSY, got %+v", bizErr)
	}
}

// The callee has just answered and the caller hangs up at the same time (ANSWERED -> ENDED hangup, never CONNECTED) -> recorded as canceled.
func TestAnsweredThenHangupRecordedAsCanceled(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "d1"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")
	if _, be := f.svc.AcceptCall(ctx, Actor{callee, "d2"}, callID); be != nil {
		t.Fatalf("accept: %+v", be)
	}
	if _, be := f.svc.EndCall(ctx, Actor{caller, "d1"}, callID); be != nil {
		t.Fatalf("end: %+v", be)
	}
	c := f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonHangup || c.ConnectedAt != 0 {
		t.Fatalf("want ENDED(hangup) never connected, got %s(%s) connectedAt=%d", c.State, c.EndReason, c.ConnectedAt)
	}
	if got := nostrCallState(c); got != nostrStateCanceled {
		t.Fatalf("never-connected call must be recorded canceled, got %q", got)
	}
}

// connectedDM builds a CONNECTED 1v1 call with both parties in the room.
func connectedDM(t *testing.T, f *fixture) (callID, caller, callee string) {
	t.Helper()
	ctx := apicontext.New()
	caller, callee = randHex(t), randHex(t)
	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID = res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")
	if _, be := f.svc.AcceptCall(ctx, Actor{callee, "d1"}, callID); be != nil {
		t.Fatalf("accept: %+v", be)
	}
	f.joinedFact(t, callID, callee, "s2")
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("want CONNECTED, got %s", c.State)
	}
	return callID, caller, callee
}

func waitState(t *testing.T, f *fixture, callID string, want call.State, within time.Duration) *call.Call {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		c := f.call(t, callID)
		if c.State == want || time.Now().After(deadline) {
			return c
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// The leave confirmation expiry is judged finally by the in-process timer directly without waiting for the scan (this test does not run the scanner).
func TestLeaveConfirmTimerEndsWithoutScanner(t *testing.T) {
	f := newFixture(t, nil)
	f.svc.preciseLeaveConfirm = true
	f.svc.timers.LeaveConfirm = 200 * time.Millisecond
	callID, caller, callee := connectedDM(t, f)

	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{RoomExists: true, Participants: []mediaprovider.Participant{
		{UserID: caller, Session: "s1", JoinedAt: f.clock.Now()},
	}}
	f.prov.mu.Unlock()
	f.leftFact(t, callID, callee, "s2")
	if c := f.call(t, callID); c.LeaveConfirmDeadlineAt == 0 {
		t.Fatal("leave confirm must be armed")
	}
	f.clock.Advance(time.Second) // the business clock passes the deadline; the timer fires after about 300ms of real time

	c := waitState(t, f, callID, call.StateEnded, 3*time.Second)
	if c.State != call.StateEnded || c.EndReason != call.ReasonNetwork {
		t.Fatalf("timer must end the call ENDED(network), got %s(%s)", c.State, c.EndReason)
	}
}

// No wrongful hang-up: within the confirmation window the peer comes back with a new session (reconnect changes the session) -> the deadline is cleared, and when the timer fires there is no outbound call and no ending.
func TestLeaveConfirmTimerSparesRejoin(t *testing.T) {
	f := newFixture(t, nil)
	f.svc.preciseLeaveConfirm = true
	f.svc.timers.LeaveConfirm = 200 * time.Millisecond
	callID, _, callee := connectedDM(t, f)

	f.leftFact(t, callID, callee, "s2")
	f.joinedFact(t, callID, callee, "s3") // rejoin within about 0.2s (observed on Stream)
	if c := f.call(t, callID); c.LeaveConfirmDeadlineAt != 0 {
		t.Fatalf("rejoin must clear leave confirm, got %d", c.LeaveConfirmDeadlineAt)
	}
	snaps := f.prov.snapshotCalls()
	f.clock.Advance(time.Second)
	time.Sleep(600 * time.Millisecond)
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("rejoined call must stay CONNECTED, got %s(%s)", c.State, c.EndReason)
	}
	if f.prov.snapshotCalls() != snaps {
		t.Fatal("timer must not query the provider once the deadline is cleared")
	}
}

// When disabled by default (unit tests / LeaveConfirmScanOnly) no timer is set: when the deadline arrives it only waits for the scan.
func TestLeaveConfirmTimerOffKeepsScanOnly(t *testing.T) {
	f := newFixture(t, nil)
	f.svc.timers.LeaveConfirm = 100 * time.Millisecond
	callID, _, callee := connectedDM(t, f)
	f.leftFact(t, callID, callee, "s2")
	f.clock.Advance(time.Second)
	time.Sleep(400 * time.Millisecond)
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("without timer the call waits for the scanner, got %s", c.State)
	}
}
