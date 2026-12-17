package service

import (
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// busyCallOf asks the unified criteria directly: which call occupies user right now (empty = not busy).
func busyCallOf(t *testing.T, f *fixture, user string) string {
	t.Helper()
	m, err := f.svc.SessionRepo.BusyElsewhere(apicontext.New(), nil, "", []string{user}, f.clock.Now())
	if err != nil {
		t.Fatalf("busy lookup: %v", err)
	}
	return m[user]
}

func wantCallerBusy(t *testing.T, bizErr *xerror.BizError, occupying string) {
	t.Helper()
	if bizErr == nil || bizErr.Code != xerror.CodeCallerBusy {
		t.Fatalf("want CALLER_BUSY, got %+v", bizErr)
	}
	if bizErr.CallID != occupying {
		t.Fatalf("the data of CALLER_BUSY should point to the occupying call %s, got %s", occupying, bizErr.CallID)
	}
}

// Criterion 1: a person in the room cannot start another 1v1 / group call themselves (before, only dialling a 1v1 was blocked by the slot, and a person in a group could dial a 1v1 unblocked).
func TestCallerBusyWhenInGroup(t *testing.T) {
	owner, x := randHex(t), randHex(t)
	group, group2 := randHex(t), randHex(t)
	f := newFixture(t, map[string][]string{group: {owner}, group2: {owner}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner)
	_, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeDM, x, false, nil)
	wantCallerBusy(t, bizErr, callID)
	_, bizErr = f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group2, false, nil)
	wantCallerBusy(t, bizErr, callID)
	if _, err := f.svc.CallRepo.ActiveOfGroup(ctx, nil, group2); err != repo.ErrNotFound {
		t.Fatalf("a rejected group start must not leave a call row: %v", err)
	}
	// An existing call of this group does not count as busy: that is reuse / joining.
	if _, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, nil); bizErr != nil {
		t.Fatalf("reusing this group's call must not be judged busy: %+v", bizErr)
	}
	// Leaving the room means not busy, even if the call is still going on (the lone member waits in the grace period).
	f.leftFact(t, callID, owner, "s-owner")
	if occ := busyCallOf(t, f, owner); occ != "" {
		t.Fatalf("must not be busy after leaving the room, got %s", occ)
	}
}

// Criterion 3: a person who is ringing from a group invitation is blocked on all sides: dialled as 1v1 -> CALLEE_BUSY + record; invited by a second group -> removed;
// dialling a 1v1 / starting a group themselves -> CALLER_BUSY. Re-inviting to the same group is still a silent skip.
func TestGroupInviteeIsBusy(t *testing.T) {
	owner, m1, x, owner2 := randHex(t), randHex(t), randHex(t), randHex(t)
	group, group2, group3 := randHex(t), randHex(t), randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}, group2: {owner2, m1}, group3: {m1}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	if occ := busyCallOf(t, f, m1); occ != callID {
		t.Fatalf("holding an invitation means busy, got %q", occ)
	}

	_, bizErr := f.svc.CreateCall(ctx, Actor{x, "dx"}, ChatTypeDM, m1, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCalleeBusy {
		t.Fatalf("dialling an invitee who is ringing should give CALLEE_BUSY, got %+v", bizErr)
	}
	if c := f.call(t, bizErr.CallID); c.EndReason != call.ReasonBusy {
		t.Fatalf("a busy record should be written, got %s(%s)", c.State, c.EndReason)
	}

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner2, "d2"}, ChatTypeGroup, group2, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group2 create: %+v", bizErr)
	}
	if !sameSet(res.Data["busyMembers"].([]string), []string{m1}) {
		t.Fatalf("an invitee who is ringing and is invited by another group should be removed, got %#v", res.Data["busyMembers"])
	}

	_, bizErr = f.svc.CreateCall(ctx, Actor{m1, "d1"}, ChatTypeDM, x, false, nil)
	wantCallerBusy(t, bizErr, callID)
	_, bizErr = f.svc.CreateCall(ctx, Actor{m1, "d1"}, ChatTypeGroup, group3, false, nil)
	wantCallerBusy(t, bizErr, callID)

	// Inviting again to the same group: this call is excluded -> not "busy", and the existing "skip when the invitation has not expired" applies.
	ir, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m1})
	if bizErr != nil {
		t.Fatalf("re-invite: %+v", bizErr)
	}
	if bm, _ := ir.Data["busyMembers"].([]string); len(bm) != 0 {
		t.Fatalf("re-inviting to the same group must not count a ringing member as busy, got %#v", bm)
	}
}

// Criterion 2: between the creation of a 1v1 call and its terminal state both caller and callee are busy -> invited by a group -> removed (before, a person of a 1v1 who had not joined the room was rung by a group as usual).
func TestDMPartiesExcludedFromGroupInvite(t *testing.T) {
	a, b, owner := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, a, b}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{a, "da"}, ChatTypeDM, b, false, nil)
	if bizErr != nil {
		t.Fatalf("dm create: %+v", bizErr)
	}
	dmID := res.Data["callId"].(string)
	if busyCallOf(t, f, a) != dmID || busyCallOf(t, f, b) != dmID {
		t.Fatal("caller and callee of a 1v1 call are busy from the creation of the call")
	}
	gr, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{a, b})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	if !sameSet(gr.Data["busyMembers"].([]string), []string{a, b}) {
		t.Fatalf("both parties of the 1v1 call should be removed, got %#v", gr.Data["busyMembers"])
	}
}

// Criterion 4: the group initiator is busy during CREATING; after activation only presence in the room counts.
func TestGroupCallerBusyWhileCreating(t *testing.T) {
	owner, x := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, nil)
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	if busyCallOf(t, f, owner) != callID {
		t.Fatal("the initiator should be busy during CREATING")
	}
	_, bizErr = f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeDM, x, false, nil)
	wantCallerBusy(t, bizErr, callID)
	_, bizErr = f.svc.CreateCall(ctx, Actor{x, "dx"}, ChatTypeDM, owner, false, nil)
	if bizErr == nil || bizErr.Code != xerror.CodeCalleeBusy {
		t.Fatalf("dialling an initiator in CREATING should give CALLEE_BUSY, got %+v", bizErr)
	}
}

// /accept does not delete the invitation row: accepted but not yet in the room is still busy, members[] turns into joining, and the active snapshot no longer treats it as an incoming call;
// the row is deleted when the member joins the room, and no stop-ringing is sent to the person again.
func TestAcceptKeepsInviteAsJoining(t *testing.T) {
	owner, m1, x := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	verBefore := f.call(t, callID).StateVersion
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID); bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	inv, err := f.svc.InviteRepo.Get(ctx, nil, callID, m1)
	if err != nil || inv.AcceptedAt == 0 {
		t.Fatalf("after accepting the invitation row should be kept and marked with accepted_at, got %+v err=%v", inv, err)
	}
	if want := f.clock.Now().Add(f.svc.timers.Join).UnixMilli(); inv.DeadlineAt != want {
		t.Fatalf("after accepting the deadline should be reset to 20s for joining the room: want %d got %d", want, inv.DeadlineAt)
	}
	if busyCallOf(t, f, m1) != callID {
		t.Fatal("accepted but not yet in the room should still be busy")
	}
	if _, bizErr := f.svc.CreateCall(ctx, Actor{x, "dx"}, ChatTypeDM, m1, false, nil); bizErr == nil || bizErr.Code != xerror.CodeCalleeBusy {
		t.Fatalf("dialling someone who accepted but is not yet in the room should give CALLEE_BUSY, got %+v", bizErr)
	}

	banners := f.sink.byCmd(CmdGroupBanner)
	last := banners[len(banners)-1]
	if last.Event.StateVersion <= verBefore || !hasMember(last.Event, m1, memberJoining) {
		t.Fatalf("accepting should refresh the banner and turn m1 into joining, got v%d %+v", last.Event.StateVersion, last.Event.Data["members"])
	}
	ends := 0
	for _, d := range f.sink.byCmd(CmdEnd) {
		if sameSet(d.Targets, []string{m1}) {
			ends++
		}
	}
	if ends != 1 {
		t.Fatalf("accepting while ringing should produce exactly one stop-ringing for the person themselves, got %d", ends)
	}

	// Active snapshot: an accepted row does not count as an incoming call, and a cold start must not ring again.
	snap, bizErr := f.svc.ActiveCalls(ctx, Actor{m1, "d1"})
	if bizErr != nil {
		t.Fatalf("active calls: %+v", bizErr)
	}
	for _, it := range snap.Data["calls"].([]map[string]any) {
		if it["callId"] == callID {
			if _, has := it["inviteDeadlineAt"]; has {
				t.Fatalf("an accepted row must not appear in the snapshot as an incoming call again: %+v", it)
			}
		}
	}

	// Joining the room: the row is deleted and no further stop-ringing is sent (the banner is still refreshed).
	f.joinedFact(t, callID, m1, "s-m1")
	if _, err := f.svc.InviteRepo.Get(ctx, nil, callID, m1); err != repo.ErrNotFound {
		t.Fatalf("the invitation row should be deleted after joining the room, err=%v", err)
	}
	for _, d := range f.sink.byCmd(CmdEnd) {
		if sameSet(d.Targets, []string{m1}) {
			ends--
		}
	}
	if ends != 0 {
		t.Fatal("a row that was already /accept-ed must not send stop-ringing when joining the room")
	}
	if busyCallOf(t, f, m1) != callID {
		t.Fatal("after joining the room the person stays busy as a member in the room")
	}
}

// Joining actively from the banner (no invitation row): /accept also adds an accepted row, busy until joining the room as well; there is no ringing to stop.
func TestBannerJoinIsBusyUntilJoined(t *testing.T) {
	owner, m1, x := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner)
	if busyCallOf(t, f, m1) != "" {
		t.Fatal("precondition: someone who was not invited is not busy")
	}
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID); bizErr != nil {
		t.Fatalf("banner join: %+v", bizErr)
	}
	if busyCallOf(t, f, m1) != callID {
		t.Fatal("after joining from the banner the person should be busy until joining the room")
	}
	if _, bizErr := f.svc.CreateCall(ctx, Actor{x, "dx"}, ChatTypeDM, m1, false, nil); bizErr == nil || bizErr.Code != xerror.CodeCalleeBusy {
		t.Fatalf("want CALLEE_BUSY, got %+v", bizErr)
	}
	banners := f.sink.byCmd(CmdGroupBanner)
	if !hasMember(banners[len(banners)-1].Event, m1, memberJoining) {
		t.Fatalf("someone who joined from the banner should be listed as joining, got %+v", banners[len(banners)-1].Event.Data["members"])
	}
	for _, d := range f.sink.byCmd(CmdEnd) {
		if sameSet(d.Targets, []string{m1}) {
			t.Fatal("someone who was not ringing must not receive stop-ringing")
		}
	}
}

// Accepted but not in the room after 20s: the scan clears the row, the list drops the person and they are no longer busy; when invited again later they return to the ringing state (no leftover joining).
func TestAcceptedInviteExpiresWhenNotJoined(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	f.joinedFact(t, callID, m2, "s-m2") // keep two people in the room so that the call does not enter the grace period after expiry
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID); bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	before := len(f.sink.byCmd(CmdGroupBanner))

	f.clock.Advance(f.svc.timers.Join + time.Second)
	f.svc.scanOnce(ctx)

	if _, err := f.svc.InviteRepo.Get(ctx, nil, callID, m1); err != repo.ErrNotFound {
		t.Fatalf("the row should be cleared on expiry, err=%v", err)
	}
	if busyCallOf(t, f, m1) != "" {
		t.Fatal("must not be busy any more after expiry")
	}
	banners := f.sink.byCmd(CmdGroupBanner)
	if len(banners) != before+1 || hasMember(banners[len(banners)-1].Event, m1, memberJoining) ||
		hasMember(banners[len(banners)-1].Event, m1, memberRinging) {
		t.Fatalf("expiry should refresh the banner once and m1 must not be in the list, got %d->%d %+v", before, len(banners), banners[len(banners)-1].Event.Data["members"])
	}

	// Invited again: Refresh revives the expired row, and accepted_at must be cleared.
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m1}); bizErr != nil {
		t.Fatalf("re-invite: %+v", bizErr)
	}
	// The row was already deleted by the scan, so this is a fresh insert; the "expire after accepting -> row still there -> invite again" sequence is run once more to cover the Refresh path.
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID); bizErr != nil {
		t.Fatalf("accept again: %+v", bizErr)
	}
	f.clock.Advance(f.svc.timers.Join + time.Second)
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m1}); bizErr != nil {
		t.Fatalf("re-invite after accepted expiry: %+v", bizErr)
	}
	inv, err := f.svc.InviteRepo.Get(ctx, nil, callID, m1)
	if err != nil || inv.AcceptedAt != 0 || !inv.ValidAt(f.clock.Now()) {
		t.Fatalf("a renewed invitation should return to the ringing state, got %+v err=%v", inv, err)
	}
}
