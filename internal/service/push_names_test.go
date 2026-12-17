package service

import (
	"slices"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// The username / groupName of push payloads take the display names reported by the client and are no longer hard-coded as "mosavi".
// Exception: an empty groupName of a group /pushMessage is silently dropped by Moss, so pushDisplayName is the fallback when none was reported.
func TestPushNamesInPayloads(t *testing.T) {
	p, cap := newTestPushServer(t)
	ctx := apicontext.New()
	named := func(cmd, callID string, data map[string]any, user, group string) Event {
		e := testEvent(cmd, callID, 3, data)
		e.PushUsername, e.PushGroupName = user, group
		return e
	}
	dm := map[string]any{"callId": "c1", "chatType": 1, "callerPubkey": "caller-1"}
	grp := map[string]any{"callId": "c2", "chatType": 2, "groupId": "group-1"}

	p.WakeOffline(ctx, Delivery{Targets: []string{"callee-1"}, Event: named(CmdIncoming, "c1", dm, "Alice", "")}, []string{"callee-1"})
	p.PushMissed(ctx, Delivery{Targets: []string{"m1"}, Event: named(CmdMissed, "c2", grp, "Alice", "Team")})
	p.PushMissed(ctx, Delivery{Targets: []string{"m1"}, Event: named(CmdMissed, "c2", grp, "", "")})
	p.PushRingCancel(ctx, Delivery{Targets: []string{"callee-1"}, Event: named(CmdRingCancel, "c1", dm, "Alice", "")})
	p.PushRingCancel(ctx, Delivery{Targets: []string{"m1"}, Event: named(CmdRingCancel, "c2", grp, "", "")})

	want := []struct{ path, user, group string }{
		{"/pushMessage", "Alice", ""},         // 1v1 incoming call: the payload has no groupName field
		{"/pushMessage", "Alice", "Team"},     // group missed call: the reported values
		{"/pushMessage", "", pushDisplayName}, // group missed call, nothing reported: username empty, groupName falls back
		{"/cancelCall", "Alice", ""},          // 1v1 cancel
		{"/cancelCall", "", ""},               // group cancel with nothing reported: an empty string is sent (Moss does not validate it)
	}
	if cap.count() != len(want) {
		t.Fatalf("want %d posts, got %d", len(want), cap.count())
	}
	for i, w := range want {
		b := cap.bodies[i]
		group, _ := b["groupName"].(string)
		if cap.paths[i] != w.path || b["username"] != w.user || group != w.group {
			t.Fatalf("#%d: want %s username=%q groupName=%q, got %s %v", i, w.path, w.user, w.group, cap.paths[i], b)
		}
	}
}

// The display names are persisted from the API and follow the call into pushes sent later: 1v1 / group incoming calls use the caller name, an /invite incoming call uses the inviter name,
// a group name missing at call creation is filled in by /invite, and a missed call (sent by the scanner) reads the value in the database.
func TestCallNamesFlowToPushEvents(t *testing.T) {
	owner, m1, m2, caller, callee := randHex(t), randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	res, be := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil, PushNames{Username: "Caller"})
	if be != nil {
		t.Fatalf("dm create: %+v", be)
	}
	dmID := res.Data["callId"].(string)
	f.joinedFact(t, dmID, caller, "s-dm")
	assertPushNames(t, f, dmID, CmdIncoming, callee, "Caller", "")

	res, be = f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1}, PushNames{Username: "Owner"})
	if be != nil {
		t.Fatalf("group create: %+v", be)
	}
	gID := res.Data["callId"].(string)
	f.joinedFact(t, gID, owner, "s-owner")
	assertPushNames(t, f, gID, CmdIncoming, m1, "Owner", "")

	if _, be := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, gID, []string{m2}, PushNames{Username: "Owner Renamed", GroupName: "Team"}); be != nil {
		t.Fatalf("invite: %+v", be)
	}
	assertPushNames(t, f, gID, CmdIncoming, m2, "Owner Renamed", "Team")
	if c := f.call(t, gID); c.GroupName != "Team" || c.CallerName != "Owner" {
		t.Fatalf("the group name should be filled in by /invite and the caller name unchanged, got %q / %q", c.GroupName, c.CallerName)
	}

	f.clock.Advance(46 * time.Second) // the ringing of m1 / m2 expires -> missed-call notice
	f.svc.scanOnce(ctx)
	assertPushNames(t, f, gID, CmdMissed, m1, "Owner", "Team")
}

func assertPushNames(t *testing.T, f *fixture, callID, cmd, target, user, group string) {
	t.Helper()
	for _, d := range f.sink.byCmd(cmd) {
		if d.Event.CallID != callID || !slices.Contains(d.Targets, target) {
			continue
		}
		if d.Event.PushUsername != user || d.Event.PushGroupName != group {
			t.Fatalf("%s → %s: want %q / %q, got %q / %q", cmd, target[:8], user, group, d.Event.PushUsername, d.Event.PushGroupName)
		}
		return
	}
	t.Fatalf("no %s delivered to %s", cmd, target[:8])
}

// A DM missed-call notice (Push-003) without a reported username falls back to pushDisplayName; otherwise the push service generates an empty
// title / body and iOS shows nothing. A reported value is kept; the incoming-call VoIP (Push-001) keeps an empty value (it is the CallKit caller name).
func TestDMMissedUsernameFallback(t *testing.T) {
	p, cap := newTestPushServer(t)
	ctx := apicontext.New()
	dm := map[string]any{"callId": "call-m7", "chatType": 1, "callerPubkey": "caller-7"}
	named := func(cmd, user string) Event {
		e := testEvent(cmd, "call-m7", 3, dm)
		e.PushUsername = user
		return e
	}

	p.PushMissed(ctx, Delivery{Targets: []string{"callee-7"}, Event: named(CmdMissed, "")})
	p.PushMissed(ctx, Delivery{Targets: []string{"callee-7"}, Event: named(CmdMissed, "Bob")})
	p.WakeOffline(ctx, Delivery{Targets: []string{"callee-7"}, Event: named(CmdIncoming, "")}, []string{"callee-7"})

	want := []struct {
		user    string
		hasVoip bool
	}{
		{pushDisplayName, false}, // missed, not reported: fallback
		{"Bob", false},           // missed, reported: kept
		{"", true},               // incoming VoIP, not reported: unchanged
	}
	if cap.count() != len(want) {
		t.Fatalf("want %d posts, got %d", len(want), cap.count())
	}
	for i, w := range want {
		b := cap.bodies[i]
		voip, _ := b["voipData"].(string)
		if cap.paths[i] != p.pushMessagePath() || b["username"] != w.user || (voip != "") != w.hasVoip {
			t.Fatalf("#%d: want username=%q voip=%v, got %s %v", i, w.user, w.hasVoip, cap.paths[i], b)
		}
	}
}
