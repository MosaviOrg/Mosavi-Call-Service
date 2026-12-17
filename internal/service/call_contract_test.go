package service

import (
	"strings"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// The exp of the provider room is set once to the maximum duration when the room is created and is **never rewritten** afterwards.
//
// Rewriting the provider room exp as the state progresses would be a misreading of the design:
// the staged schedule (creation + 20s / join + 45s / accept + 20s) consists of the **server's own fallback check points**
// (the deadline scan decides that a call died halfway and closes it early through the room deletion task), not room attributes to be synchronized to the provider.
// This test pins two things: the exp at room creation = room_exp_at (maximum duration), and zero rewrites throughout.
func TestDMRoomExpiryIsFixedAtCreation(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	c := f.call(t, callID)

	if got := f.prov.expiryOf(callID).UnixMilli(); got != c.RoomExpAt {
		t.Fatalf("the exp at room creation must be set once to room_exp_at (maximum duration): want %d, got %d", c.RoomExpAt, got)
	}

	// Run through the whole connection flow; exp never moves.
	f.joinedFact(t, callID, caller, "s-caller")
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "de"}, callID); bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	f.joinedFact(t, callID, callee, "s-callee")

	if got := f.prov.expiryOf(callID).UnixMilli(); got != c.RoomExpAt {
		t.Fatalf("exp must not be rewritten: want %d, got %d", c.RoomExpAt, got)
	}
	if n := f.prov.expiryRewrites(callID); n != 0 {
		t.Fatalf("room exp rewriting must never be called, got %d calls", n)
	}
}

// The credential response does not send roomExpAt, and joinDeadlineAt = server deadline + 5s client margin.
//
// roomExpAt is not sent: it is the maximum room duration (fixed once at room creation) and has no UI use before connection;
// a client receiving it in these two responses could only misuse it.
//
// The extra 5s: the client uses it only to decide "when to stop waiting", and the margin guarantees the client never gives up before the server
// and declares dead a call the server is still advancing. Do not fix "server 20s, client 25s" as a bug.
func TestDMCredentialResponseShape(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)

	if _, ok := res.Data["roomExpAt"]; ok {
		t.Fatal("the create response should not send roomExpAt (the values of the first three stages have a lifetime of seconds only)")
	}
	if res.Data["chatType"] != 1 {
		t.Fatalf("chatType should be the integer 1, got %#v", res.Data["chatType"])
	}
	if _, ok := res.Data["callType"]; ok {
		t.Fatal("callType has been renamed to chatType")
	}
	c := f.call(t, callID)
	if got := res.Data["joinDeadlineAt"].(int64); got != c.FirstJoinDeadlineAt+5000 {
		t.Fatalf("joinDeadlineAt should be the server deadline + 5s: server=%d, got=%d", c.FirstJoinDeadlineAt, got)
	}
	// ringDeadlineAt: ringing starts only when the caller has joined the room and the call is activated; at creation it is taken as "activated at the join deadline", i.e. join deadline + ring duration, plus 15s.
	ringDDL := res.Data["ringDeadlineAt"].(int64)
	if want := c.FirstJoinDeadlineAt + f.svc.timers.Ring.Milliseconds() + 15000; ringDDL != want {
		t.Fatalf("ringDeadlineAt should be the latest join + ring duration + 15s: want=%d, got=%d", want, ringDDL)
	}

	f.joinedFact(t, callID, caller, "s1")
	if c = f.call(t, callID); c.RingDeadlineAt == 0 || c.RingDeadlineAt+15000 > ringDDL {
		t.Fatalf("the ringDeadlineAt of the create response must not be earlier than the server ring deadline + 15s: server=%d, resp=%d", c.RingDeadlineAt, ringDDL)
	}
	ra, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "de"}, callID)
	if bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	if _, ok := ra.Data["roomExpAt"]; ok {
		t.Fatal("the accept response should not send roomExpAt")
	}
	c = f.call(t, callID)
	if got := ra.Data["joinDeadlineAt"].(int64); got != c.JoinDeadlineAt+5000 {
		t.Fatalf("accept joinDeadlineAt should be the server deadline + 5s: server=%d, got=%d", c.JoinDeadlineAt, got)
	}
}

// A crash after accepting = the call is over, and rejoining the room is not allowed.
//
// Only a **resend within the same process because the response was lost** is kept: the client retry policy of /accept is a 5s timeout
// with 2 retries; if an accept that succeeded but whose response was lost cannot get credentials, a single lost packet
// means a call that cannot be made. The two are told apart by the join deadline: a resend can only happen in the few seconds while the process is alive.
func TestAcceptNoReentryAfterCrash(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")

	if _, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "d1"}, callID); bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}

	// A resend within the deadline -> credentials are still obtained (the positive case of a lost response; do not block it when tightening).
	again, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "d1"}, callID)
	if bizErr != nil || again.Data["token"] == "" {
		t.Fatalf("a resend within the deadline must re-issue credentials: %+v %+v", again, bizErr)
	}

	// Past the join deadline -> handled as "a crash after accepting", no re-entry.
	f.clock.Advance(21 * time.Second)
	_, bizErr = f.svc.AcceptCall(ctx, Actor{callee, "d1"}, callID)
	if bizErr == nil || bizErr.Code != xerror.CodeCallStateInvalid {
		t.Fatalf("re-entry must not be allowed after the deadline, want CALL_STATE_INVALID, got %+v", bizErr)
	}
}

// Active snapshot: 1v1 returns only RINGING, contains no serverTime, and group calls carry members.
func TestActiveSnapshotShape(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	// A 1v1 call staying in CALLER_JOINING (not ringing) -> not in the snapshot.
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)

	snap, bizErr := f.svc.ActiveCalls(ctx, Actor{caller, "dc"})
	if bizErr != nil {
		t.Fatalf("active: %+v", bizErr)
	}
	if _, ok := snap.Data["serverTime"]; ok {
		t.Fatal("serverTime has been removed: whether a deadline has passed is decided by the client with local time")
	}
	if n := len(snap.Data["calls"].([]map[string]any)); n != 0 {
		t.Fatalf("CALLER_JOINING should not be in the snapshot, got %d", n)
	}

	// Advanced to RINGING -> in the snapshot, chatType is an integer, and there is no acceptedByThisDevice.
	f.joinedFact(t, callID, caller, "s1")
	snap, _ = f.svc.ActiveCalls(ctx, Actor{callee, "de"})
	items := snap.Data["calls"].([]map[string]any)
	if len(items) != 1 || items[0]["callId"] != callID {
		t.Fatalf("RINGING should be in the snapshot: %+v", items)
	}
	if items[0]["chatType"] != 1 {
		t.Fatalf("chatType should be the integer 1, got %#v", items[0]["chatType"])
	}
	if _, ok := items[0]["acceptedByThisDevice"]; ok {
		t.Fatal("acceptedByThisDevice has been removed (1v1 returns only RINGING, so it would always be false)")
	}
	// The server judges unanswered at activation + 45s; the ringDeadlineAt sent down is only a fallback = server deadline + 15s (the same basis as the create response),
	// and the incoming-call event (WS / push extra) is consistent with the active snapshot.
	rc := f.call(t, callID)
	if rc.RingDeadlineAt != f.clock.Now().Add(45*time.Second).UnixMilli() {
		t.Fatalf("the server unanswered deadline should be activation + 45s, got %d", rc.RingDeadlineAt)
	}
	if got := items[0]["ringDeadlineAt"]; got != rc.RingDeadlineAt+15000 {
		t.Fatalf("the snapshot ringDeadlineAt should be the server deadline + 15s: server=%d, got=%v", rc.RingDeadlineAt, got)
	}
	inc := f.sink.byCmd(CmdIncoming)
	if len(inc) == 0 || inc[len(inc)-1].Event.Data["ringDeadlineAt"] != rc.RingDeadlineAt+15000 {
		t.Fatal("the ringDeadlineAt of the incoming-call event should match the snapshot (server deadline + 15s)")
	}

	// After accepting -> no longer in the snapshot (a call that is connected cannot be restored from a snapshot, and putting it there would only lure the client into doing the wrong thing).
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "de"}, callID); bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	snap, _ = f.svc.ActiveCalls(ctx, Actor{callee, "de"})
	if n := len(snap.Data["calls"].([]map[string]any)); n != 0 {
		t.Fatalf("ANSWERED should not be in the snapshot, got %d", n)
	}

	// Group: carries members (in the room + still ringing), replacing the ringing that used to be given only once in the /join response.
	gres, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	gid := gres.Data["callId"].(string)
	f.joinedFact(t, gid, owner, "s-owner")

	gsnap, _ := f.svc.ActiveCalls(ctx, Actor{m1, "d1"})
	gitems := gsnap.Data["calls"].([]map[string]any)
	if len(gitems) != 1 {
		t.Fatalf("a group call should be in the snapshot: %+v", gitems)
	}
	if gitems[0]["chatType"] != 2 {
		t.Fatalf("group chatType should be the integer 2, got %#v", gitems[0]["chatType"])
	}
	members, ok := gitems[0]["members"].([]map[string]any)
	if !ok {
		t.Fatalf("a group item must carry members, got %+v", gitems[0])
	}
	var inRoom, ringing int
	for _, m := range members {
		switch m["status"] {
		case memberInRoom:
			inRoom++
		case memberRinging:
			ringing++
		}
	}
	if inRoom != 1 || ringing != 1 {
		t.Fatalf("members should contain 1 in the room + 1 ringing, got %+v", members)
	}
	if gitems[0]["inviteDeadlineAt"] == nil || gitems[0]["inviterPubkey"] != owner {
		t.Fatalf("an invitee should see their own invitation: %+v", gitems[0])
	}
}

// The data of a downlink event is the CallSnapshot: field by field identical to the entry of the active snapshot.
// This is the premise of "the client maintains only one set of parsing and state-applying logic" and deserves to be pinned on its own.
func TestEventPayloadIsSnapshot(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")

	ds := f.sink.byCmd(CmdIncoming)
	if len(ds) != 1 {
		t.Fatalf("want 1 call.incoming, got %d", len(ds))
	}
	got := ds[0].Event.Data

	snap, _ := f.svc.ActiveCalls(ctx, Actor{callee, "de"})
	want := snap.Data["calls"].([]map[string]any)[0]

	for _, k := range []string{"callId", "chatType", "conversationId", "state",
		"stateVersion", "isVideo", "roomExpAt", "callerPubkey", "calleePubkey", "ringDeadlineAt"} {
		if got[k] != want[k] {
			t.Fatalf("field %s differs between event and snapshot: event=%#v snapshot=%#v", k, got[k], want[k])
		}
	}
	if len(got) != len(want) {
		t.Fatalf("the field sets of event and snapshot must be identical: event=%+v snapshot=%+v", got, want)
	}

	// The envelope no longer repeats callId / stateVersion, and there is no selfContained.
	if _, ok := got["cmd"]; ok {
		t.Fatal("there must be no cmd in data")
	}
	if ds[0].Event.Data["state"] != call.StateRinging {
		t.Fatalf("state: %#v", ds[0].Event.Data["state"])
	}
}

// The length of provider identifiers has no upper limit.
//
// Test fixtures must use the real provider id format (67 characters) rather than short ids such as
// "evt-"+hex (16 characters), and also extreme lengths far above any assumed column width, which
// pins that a column storing provider identifiers must not be given a width by guesswork.
func TestVendorIDsHaveNoLengthCeiling(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)

	// Real provider format: {domainId}-{eventType}-{uuid}-{unixMillis}, 67 characters.
	realFormat := "23242-ptcpt-join-8e9cb04d-9fa6-4286-82b5-f9019a23143f-1787725502125"
	if len(realFormat) != 67 {
		t.Fatalf("the sample length should be 67, got %d", len(realFormat))
	}
	// session_id is also the original value issued by the provider and goes through the same overflow path, so it is pushed to the extreme length too.
	longSession := strings.Repeat("s", 200)
	if retry := f.svc.ApplyFact(ctx, &mediaprovider.Fact{
		Kind: mediaprovider.FactParticipantJoined, Room: mediaprovider.RoomRef{Name: callID},
		UserID: caller, Session: mediaprovider.SessionID(longSession), OccurredAt: f.clock.Now(),
		ProviderEventID: realFormat,
	}); retry {
		t.Fatal("a real 67-character event id must be storable")
	}
	if c := f.call(t, callID); c.State != call.StateRinging {
		t.Fatalf("the fact must really take effect (not merely raise no error): want RINGING, got %s", c.State)
	}

	// Extreme length: a provider may change its format without notice, and this guarantees that a further change cannot overflow it.
	extreme := strings.Repeat("x", 300)
	if retry := f.svc.ApplyFact(ctx, &mediaprovider.Fact{
		Kind: mediaprovider.FactParticipantLeft, Room: mediaprovider.RoomRef{Name: callID},
		UserID: caller, Session: mediaprovider.SessionID(longSession), OccurredAt: f.clock.Now(),
		ProviderEventID: extreme,
	}); retry {
		t.Fatal("a 300-character event id must be storable")
	}
}

// A group CREATING snapshot always carries creatingDeadlineAt: after the room is created the creating deadline is cleared and the first-join deadline is used instead
// (a missing field makes the client drop the whole message).
func TestGroupCreatingSnapshotDeadline(t *testing.T) {
	c := &call.Call{CallType: call.CallTypeGroup, State: call.StateCreating, FirstJoinDeadlineAt: 123}
	if got := snapshotOf(c, snapView{})["creatingDeadlineAt"]; got != int64(123) {
		t.Fatalf("after the room is created the first-join deadline should be used, got %v", got)
	}
	c.CreatingDeadlineAt = 99
	if got := snapshotOf(c, snapView{})["creatingDeadlineAt"]; got != int64(99) {
		t.Fatalf("before the room is created the creating deadline should be used, got %v", got)
	}
}

// The params of call.toast is always present: a text without placeholders also gets an empty object.
func TestToastParamsAlwaysPresent(t *testing.T) {
	if p, ok := evToast("c1", "call_plain_tip", 1, nil).Data["params"].(map[string]any); !ok || p == nil {
		t.Fatalf("params must always be present, got %#v", evToast("c1", "call_plain_tip", 1, nil).Data)
	}
}
