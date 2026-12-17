package service

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// activeGroupWithRinging builds an activated group call: owner in the room, invitees ringing.
func activeGroupWithRinging(t *testing.T, f *fixture, group, owner string, invitees ...string) string {
	t.Helper()
	res, bizErr := f.svc.CreateCall(apicontext.New(), Actor{owner, "do"}, ChatTypeGroup, group, false, invitees)
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner") // the first one in the room -> ACTIVE, invitations and the initial banner are sent
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("precondition: should be ACTIVE, got %s", c.State)
	}
	return callID
}

// Invitation expiry: the server clears the invitation row and resends the banner, so the person who timed out disappears from the ringing in members[].
// Stopping the ringing is still the job of the local client timer, and the server sends no EV-002.
func TestInviteExpiryRefreshesRoster(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	f.joinedFact(t, callID, m2, "s-m2") // keep two people in the room so that the call does not enter the empty-room grace period after expiry

	before := len(f.sink.byCmd(CmdGroupBanner))
	verBefore := f.call(t, callID).StateVersion

	f.clock.Advance(46 * time.Second) // invitation deadline 45s
	f.svc.scanOnce(ctx)

	banners := f.sink.byCmd(CmdGroupBanner)
	if len(banners) != before+1 {
		t.Fatalf("an expired invitation should resend the banner once, got %d -> %d", before, len(banners))
	}
	last := banners[len(banners)-1]
	if last.Event.StateVersion <= verBefore {
		t.Fatalf("the resent banner must carry a greater version (the fence drops equal versions): %d -> %d", verBefore, last.Event.StateVersion)
	}
	for _, m := range last.Event.Data["members"].([]map[string]any) {
		if m["userPubkey"] == m1 {
			t.Fatalf("the member who timed out must not still be in the list: %v", last.Event.Data["members"])
		}
	}
	// Stopping the ringing is the client's business: the server must not send EV-002 for the timeout.
	for _, d := range f.sink.byCmd(CmdEnd) {
		if sameSet(d.Targets, []string{m1}) {
			t.Fatal("the timeout must not send a stop-ringing event (the local client timer is responsible)")
		}
	}
	if invs, err := f.svc.InviteRepo.ListValid(ctx, nil, callID, f.clock.Now()); err != nil || len(invs) != 0 {
		t.Fatalf("the expired invitation row should be cleaned up, got %d rows err=%v", len(invs), err)
	}
}

// The last invitation expires + only the initiator is left in the room -> enters the empty-room grace period immediately (before, it had to wait for the 30s presence
// reconciliation round to notice), and **the banner is refreshed as usual**: during the grace period both the room and the banner are kept, so the list has to be accurate.
// The precondition is that someone has been in the room: a call that nobody ever joined ends directly at the deadline (TestGroupNoJoinTimeout).
func TestInviteExpiryEntersEmptyGraceAndRefreshes(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	f.joinedFact(t, callID, m2, "s-m2") // someone has been in the room -> cancel the overall "nobody joined" timer
	f.leftFact(t, callID, m2, "s-m2")   // left again, only the initiator is left in the room (m1 is still ringing, so it is not an empty room)
	before := len(f.sink.byCmd(CmdGroupBanner))

	f.clock.Advance(46 * time.Second)
	f.svc.scanOnce(ctx)

	if c := f.call(t, callID); c.State != call.StateEmptyGrace {
		t.Fatalf("the last invitation expiring means an empty room and it should enter EMPTY_GRACE, got %s", c.State)
	}
	banners := f.sink.byCmd(CmdGroupBanner)
	if len(banners) != before+1 {
		t.Fatalf("the banner is still displayed during the grace period, and it must be refreshed when the list changes, got %d -> %d", before, len(banners))
	}
	last := banners[len(banners)-1].Event
	// Assert the serialized payload: the client receives exactly these bytes, not the Go types in memory.
	raw, err := json.Marshal(last.Data)
	if err != nil {
		t.Fatalf("marshal banner: %v", err)
	}
	if !strings.Contains(string(raw), `"state":"EMPTY_GRACE"`) {
		t.Fatalf("the banner payload should reflect EMPTY_GRACE faithfully, got %s", raw)
	}
	if !strings.Contains(string(raw), `"graceDeadlineAt":`) {
		t.Fatalf("the banner during the grace period should carry graceDeadlineAt, got %s", raw)
	}
	for _, m := range last.Data["members"].([]map[string]any) {
		if m["userPubkey"] == m1 {
			t.Fatalf("the member who timed out must not still be in the list: %v", last.Data["members"])
		}
	}
}

// Legitimately invited again after expiry: the cleanup must carry the deadline<=now condition, otherwise it would also erase the
// new invitation that has just taken effect, and on the user's side the ringing would stop silently after a few seconds with no event to explain it.
func TestInviteExpirySkipsRevivedInvite(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	f.joinedFact(t, callID, m2, "s-m2")

	f.clock.Advance(46 * time.Second) // the invitation of m1 expires, and the scan has already picked this call up for processing
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m1}); bizErr != nil {
		t.Fatalf("invite again: %+v", bizErr)
	}
	// Call the handler directly: reproduce the interleaving "the scan has selected this call -> a legitimate re-invitation happens in between -> only then the cleanup runs".
	// With scanOnce the query condition would filter it out by itself, and the condition of DeleteExpired could not be tested.
	f.svc.expireInvites(ctx, callID)

	invs, err := f.svc.InviteRepo.ListValid(ctx, nil, callID, f.clock.Now())
	if err != nil {
		t.Fatalf("list invites: %v", err)
	}
	if len(invs) != 1 || invs[0].InviteePubkey != m1 {
		t.Fatalf("a freshly renewed invitation must not be cleaned up, got %+v", invs)
	}
	banners := f.sink.byCmd(CmdGroupBanner)
	if !hasMember(banners[len(banners)-1].Event, m1, memberRinging) {
		t.Fatalf("m1 should still be ringing: %v", banners[len(banners)-1].Event.Data["members"])
	}
}

// The scan is idempotent: deleting the row is the terminating condition, and the second round must not resend the banner (otherwise it would be resent every 5s until the call ends).
func TestInviteExpiryIsIdempotent(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	f.joinedFact(t, callID, m2, "s-m2")

	f.clock.Advance(46 * time.Second)
	f.svc.scanOnce(ctx)
	after := len(f.sink.byCmd(CmdGroupBanner))
	ver := f.call(t, callID).StateVersion

	f.clock.Advance(6 * time.Second)
	f.svc.scanOnce(ctx)

	if got := len(f.sink.byCmd(CmdGroupBanner)); got != after {
		t.Fatalf("the second scan round must not resend the banner, got %d -> %d", after, got)
	}
	if got := f.call(t, callID).StateVersion; got != ver {
		t.Fatalf("the second scan round must not increment the version, got %d -> %d", ver, got)
	}
}

// Scenario: an invitee declines -> only the initiator is left in the room -> enters the grace period.
// The decliner disappears from members[], and the banner of the whole group **must** be refreshed: the grace-period banner is still shown on the conversation page,
// and without a refresh a wrong list would stay up for 60s, while the grace period exactly allows others to join from the banner.
func TestRejectIntoGraceStillRefreshesBanner(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1)
	before := len(f.sink.byCmd(CmdGroupBanner))

	if _, bizErr := f.svc.EndCall(ctx, Actor{m1, "d-m1"}, callID); bizErr != nil {
		t.Fatalf("decline: %+v", bizErr)
	}
	if c := f.call(t, callID); c.State != call.StateEmptyGrace {
		t.Fatalf("after the decline only the initiator is left, it should enter EMPTY_GRACE, got %s", c.State)
	}
	banners := f.sink.byCmd(CmdGroupBanner)
	if len(banners) != before+1 {
		t.Fatalf("the decline changed the list, so the banner must be refreshed (even when entering the grace period), got %d -> %d", before, len(banners))
	}
	last := banners[len(banners)-1]
	if !sameSet(last.Targets, []string{owner, m1, m2}) {
		t.Fatalf("the banner goes to all group members, got %v", last.Targets)
	}
	raw, _ := json.Marshal(last.Event.Data)
	if strings.Contains(string(raw), m1) {
		t.Fatalf("the decliner must not still be in the list: %s", raw)
	}
	if !strings.Contains(string(raw), `"state":"EMPTY_GRACE"`) {
		t.Fatalf("the payload state should be EMPTY_GRACE: %s", raw)
	}
}
