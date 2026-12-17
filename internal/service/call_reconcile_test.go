package service

import (
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// connectDM runs the complete connection flow: create -> caller joined -> accept -> callee joined.
func connectDM(t *testing.T, f *fixture) (callID, caller, callee string) {
	t.Helper()
	ctx := apicontext.New()
	caller, callee = randHex(t), randHex(t)
	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID = res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s-caller")
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "de"}, callID); bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	f.joinedFact(t, callID, callee, "s-callee")
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("precondition: should be CONNECTED, got %s", c.State)
	}
	return
}

// Regression: the presence snapshot is an eventually consistent view with delays of up to 15s, and for a call that has just connected
// not finding anyone in the snapshot is normal. Reconciliation **must not** synthesize a left from it, or every call would die at
// the first reconciliation tick after connecting (the default snapshot of fakeProvider is exactly "the room exists, nobody in it").
func TestReconcileDoesNotKillFreshCall(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	callID, _, _ := connectDM(t, f)

	f.clock.Advance(20 * time.Second) // a typical moment at which a call would be killed wrongly
	f.svc.reconcileOnce(ctx)

	c := f.call(t, callID)
	if c.State != call.StateConnected {
		t.Fatalf("absence in a snapshot within the grace period must not kill the call: state=%s reason=%s", c.State, c.EndReason)
	}
	if c.LeaveConfirmDeadlineAt != 0 {
		t.Fatal("no left may be synthesized within the grace period (no leave-confirm deadline should be written)")
	}
	// Survive one more 5s scan round and it is still alive.
	f.clock.Advance(6 * time.Second)
	f.svc.scanOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("the scan round must not terminate it either: state=%s reason=%s", c.State, c.EndReason)
	}
}

// The safety net is kept: when the join is older than PresenceGrace and the snapshot still shows nobody (the left of the webhook was lost),
// reconciliation must synthesize a left and converge: that is its legitimate reason to exist (the provider webhooks may stop altogether).
func TestReconcileConvergesStaleAbsence(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	callID, _, _ := connectDM(t, f)

	f.clock.Advance(91 * time.Second) // beyond PresenceGrace (90s)
	f.svc.reconcileOnce(ctx)          // empty snapshot -> synthesize left for both parties, write leave-confirm

	f.clock.Advance(6 * time.Second) // past the 5s confirmation period
	f.svc.scanOnce(ctx)

	c := f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonNetwork {
		t.Fatalf("an over-age absence should converge to ENDED/network: state=%s reason=%s", c.State, c.EndReason)
	}
}

// A participant that cannot be attributed appears in the snapshot (empty userId / not one of the two parties) = the snapshot and the identity system do not match,
// and the absence it reports is likewise not trustworthy: even when over-age no left may be synthesized, only a warning is logged and it is skipped.
func TestReconcileDistrustsAnomalousSnapshot(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	callID, _, _ := connectDM(t, f)

	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists:   true,
		Participants: []mediaprovider.Participant{{UserID: "", Session: "opaque-1"}},
	}
	f.prov.mu.Unlock()

	f.clock.Advance(120 * time.Second)
	f.svc.reconcileOnce(ctx)

	c := f.call(t, callID)
	if c.State != call.StateConnected || c.LeaveConfirmDeadlineAt != 0 {
		t.Fatalf("an anomalous snapshot must not trigger a leave decision: state=%s confirm=%d", c.State, c.LeaveConfirmDeadlineAt)
	}
}

// The re-check at the end of the confirmation period follows the same evidence rule: one party really left and triggered the confirmation, while the other joined recently but the snapshot has not synchronized
// and the call must not be judged as both parties lost; the person who left is not protected by the grace period (the session is already LEFT).
func TestLeaveConfirmHonorsFreshJoin(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	callID, caller, _ := connectDM(t, f)

	// The caller really left the room (webhook), and the callee is still there (but the fake snapshot has nobody by default).
	f.clock.Advance(3 * time.Second)
	f.leftFact(t, callID, caller, "s-caller")
	f.clock.Advance(6 * time.Second)
	f.svc.scanOnce(ctx)

	// With one party gone the DM should wrap up, but the reason is the normal final judgement after confirmation, not treating the party still in the room as lost as well.
	c := f.call(t, callID)
	if !c.State.Terminal() {
		t.Fatalf("it should be terminated after one party left: state=%s", c.State)
	}
	if c.State != call.StateEnded || c.EndReason != call.ReasonNetwork {
		t.Fatalf("CONNECTED with one party leaving -> ENDED/network: state=%s reason=%s", c.State, c.EndReason)
	}
}

// Regression: a provider truncates the user_id of the token to 36 characters, so the identity in the presence snapshot is
// only ever a prefix of the full pubkey. An equality comparison would judge both parties in the room as "everyone absent";
// prefix attribution (IdentityMatches) must recognize this snapshot as "both are here", and no left may be synthesized even when over-age.
func TestReconcileTrustsTruncatedIdentityPrefix(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	callID, caller, callee := connectDM(t, f)

	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists: true,
		Participants: []mediaprovider.Participant{
			{UserID: caller[:36], Session: "opaque-1"},
			{UserID: callee[:36], Session: "opaque-2"},
		},
	}
	f.prov.mu.Unlock()

	f.clock.Advance(120 * time.Second) // far beyond PresenceGrace
	f.svc.reconcileOnce(ctx)

	c := f.call(t, callID)
	if c.State != call.StateConnected || c.LeaveConfirmDeadlineAt != 0 {
		t.Fatalf("a truncated prefix should count as present: state=%s confirm=%d", c.State, c.LeaveConfirmDeadlineAt)
	}
}

// The identity field is completely distorted (e.g. the base64 form seen in provider documentation examples) but the session id matches:
// the session is exact evidence that the provider does not truncate, and presence must be judged from it.
func TestReconcileMatchesBySessionWhenIdentityMangled(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	callID, _, _ := connectDM(t, f)

	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists: true,
		Participants: []mediaprovider.Participant{
			{UserID: "pbZ+ismP7dk=", Session: "s-caller"},
			{UserID: "Qm9ndXNJZDI=", Session: "s-callee"},
		},
	}
	f.prov.mu.Unlock()

	f.clock.Advance(120 * time.Second)
	f.svc.reconcileOnce(ctx)

	c := f.call(t, callID)
	if c.State != call.StateConnected || c.LeaveConfirmDeadlineAt != 0 {
		t.Fatalf("a session match should count as present: state=%s confirm=%d", c.State, c.LeaveConfirmDeadlineAt)
	}
}

// Regression: a group call has no "member that is not one of the two parties" check available, and a truncated identity
// could make reconciliation synthesize a left for all members in the room and kill the whole call one second after connecting. Session attribution +
// prefix tolerance must prevent that.
func TestReconcileProtectsGroupCall(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")
	f.joinedFact(t, callID, m1, "s-m1")
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("precondition: should be ACTIVE, got %s", c.State)
	}

	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists: true,
		Participants: []mediaprovider.Participant{
			{UserID: owner[:36], Session: "s-owner"},
			{UserID: m1[:36], Session: "s-m1"},
		},
	}
	f.prov.mu.Unlock()

	f.clock.Advance(120 * time.Second)
	f.svc.reconcileOnce(ctx)

	c := f.call(t, callID)
	if c.State != call.StateActive {
		t.Fatalf("members in the room of a group must not get a synthesized left: state=%s reason=%s", c.State, c.EndReason)
	}
}

// Attribution rule table of snapshotAnomaly: session exact match / 1v1 identity prefix match -> trusted;
// cannot be attributed (a foreign full id, an empty identity, an unknown group session) -> the whole snapshot is untrusted.
func TestSnapshotAnomalyAttribution(t *testing.T) {
	caller := "5c277ff4826e19674fee5e3757e8fe72b96b3d044bc074b7bb805c35d0797fb7"
	callee := "6e5ddd1c0c63aa340d96a2d9269217cb72e5f1b9388274176b3b10194863cd33"
	dm := &call.Call{CallType: call.CallTypeOneToOne, CallerPubkey: caller, CalleePubkey: callee}
	grp := &call.Call{CallType: call.CallTypeGroup}
	snap := func(userID, sess string) mediaprovider.Presence {
		return mediaprovider.Presence{RoomExists: true,
			Participants: []mediaprovider.Participant{{UserID: userID, Session: mediaprovider.SessionID(sess)}}}
	}
	known := map[string]bool{"s-known": true}

	cases := []struct {
		name    string
		c       *call.Call
		p       mediaprovider.Presence
		anomaly bool
	}{
		{"1v1 truncated prefix matches", dm, snap(caller[:36], "opaque"), false},
		{"1v1 full identity matches", dm, snap(callee, "opaque"), false},
		{"1v1 session matches with a distorted identity", dm, snap("pbZ+ismP7dk=", "s-known"), false},
		{"1v1 foreign full id", dm, snap("c2b7f2da9787327b3d62a0da8db3496532e46a1f06df33554099e1defd5546fb", "opaque"), true},
		{"1v1 empty identity and unknown session", dm, snap("", "opaque"), true},
		{"1v1 prefix too short does not count", dm, snap(caller[:12], "opaque"), true},
		{"group session matches", grp, snap(caller[:36], "s-known"), false},
		{"group unknown session", grp, snap(caller[:36], "opaque"), true},
	}
	for _, tc := range cases {
		if got := snapshotAnomaly(tc.c, tc.p, known) != ""; got != tc.anomaly {
			t.Errorf("%s: anomaly=%v, want %v", tc.name, got, tc.anomaly)
		}
	}
}
