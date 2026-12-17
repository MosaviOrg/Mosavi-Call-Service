package service

import (
	"testing"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// The active snapshot records "awake" (moss.PushIOSCancelSkipAwake): a callee device fetching the snapshot while ringing is recorded (bare device ID, lower case),
// the caller fetching its own snapshot is not recorded; when awake is not configured (switch off) nothing is recorded.
func TestActiveCallsMarksCalleeDeviceAwake(t *testing.T) {
	f := newFixture(t, nil)
	rung := &fakeRung{}
	f.svc.awake = rung
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)

	// Not ringing: it is not in the snapshot and is not recorded.
	if _, bizErr := f.svc.ActiveCalls(ctx, Actor{callee, "IPHONE-1_2026-11-16T10:00:00Z"}); bizErr != nil {
		t.Fatalf("active: %+v", bizErr)
	}
	if len(rung.awake[callID]) != 0 {
		t.Fatalf("a call that is not ringing must not record awake, got %v", rung.awake[callID])
	}

	f.joinedFact(t, callID, caller, "s1")
	if _, bizErr := f.svc.ActiveCalls(ctx, Actor{callee, "IPHONE-1_2026-11-16T10:00:00Z"}); bizErr != nil {
		t.Fatalf("active: %+v", bizErr)
	}
	if _, bizErr := f.svc.ActiveCalls(ctx, Actor{caller, "caller-dev"}); bizErr != nil {
		t.Fatalf("active: %+v", bizErr)
	}
	if got := rung.awake[callID]; !sameSet(got, []string{voipAwakeMember(callee, "iphone-1")}) {
		t.Fatalf("only the callee device is recorded (pubkey|bare ID, lower case), got %v", got)
	}

	// A recording failure does not affect the snapshot itself.
	rung.failAwake = true
	snap, bizErr := f.svc.ActiveCalls(ctx, Actor{callee, "iphone-2"})
	if bizErr != nil || len(snap.Data["calls"].([]map[string]any)) != 1 {
		t.Fatalf("the snapshot is still returned when recording fails: %+v %+v", snap, bizErr)
	}

	// Switch off: awake is nil and nothing is recorded.
	f.svc.awake = nil
	rung.failAwake = false
	if _, bizErr := f.svc.ActiveCalls(ctx, Actor{callee, "iphone-3"}); bizErr != nil {
		t.Fatalf("active: %+v", bizErr)
	}
	if got := rung.awake[callID]; !sameSet(got, []string{voipAwakeMember(callee, "iphone-1")}) {
		t.Fatalf("nothing should be recorded when the switch is off, got %v", got)
	}
}

// Group: only people holding a valid, unaccepted invitation are recorded as awake; group members who were not invited (only see the banner) and the initiator are not recorded.
func TestActiveCallsMarksOnlyInvitedGroupMembers(t *testing.T) {
	owner, invited, bystander := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, invited, bystander}})
	rung := &fakeRung{}
	f.svc.awake = rung
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{invited})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	gid := res.Data["callId"].(string)
	f.joinedFact(t, gid, owner, "s-owner")

	for _, a := range []Actor{{owner, "dev-owner"}, {invited, "dev-invited"}, {bystander, "dev-bystander"}} {
		snap, bizErr := f.svc.ActiveCalls(ctx, a)
		if bizErr != nil {
			t.Fatalf("active: %+v", bizErr)
		}
		// All three can see this call in the snapshot (the uninvited one sees a banner); the only difference is whether awake is recorded.
		if n := len(snap.Data["calls"].([]map[string]any)); n != 1 {
			t.Fatalf("the snapshot of %.8s should contain this group call, got %d", a.Pubkey, n)
		}
	}
	if got := rung.awake[gid]; !sameSet(got, []string{voipAwakeMember(invited, "dev-invited")}) {
		t.Fatalf("only invitees are recorded, got %v", got)
	}
}
