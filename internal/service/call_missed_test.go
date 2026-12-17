package service

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// ringingDM builds a 1v1 call and lets the caller join the room -> RINGING.
func ringingDM(t *testing.T, f *fixture, caller, callee string) string {
	t.Helper()
	res, be := f.svc.CreateCall(apicontext.New(), Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if be != nil {
		t.Fatalf("create: %+v", be)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s-"+callID)
	if c := f.call(t, callID); c.State != call.StateRinging {
		t.Fatalf("precondition: should be RINGING, got %s", c.State)
	}
	return callID
}

// missedFor returns the recipients and the snapshot state of the missed-call notices (Push-003) sent for callID.
func missedFor(f *fixture, callID string) (targets []string, states []string) {
	for _, d := range f.sink.byCmd(CmdMissed) {
		if d.Event.CallID == callID {
			targets = append(targets, d.Targets...)
			states = append(states, fmt.Sprint(d.Event.Data["state"]))
		}
	}
	return targets, states
}

// 1v1: the callee rang but did not answer (caller cancels, ring timeout) -> a missed-call notice is added, for the callee only (same basis as the legacy service).
func TestDMMissedNoticeWhenCalleeRangButNeverAnswered(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a, b, c, d := randHex(t), randHex(t), randHex(t), randHex(t)

	canceled := ringingDM(t, f, a, b)
	if _, be := f.svc.EndCall(ctx, Actor{a, "dc"}, canceled); be != nil {
		t.Fatalf("caller cancel: %+v", be)
	}
	if got, states := missedFor(f, canceled); !sameSet(got, []string{b}) || states[0] != string(call.StateCanceled) {
		t.Fatalf("caller cancel: the missed-call notice should go to the callee only and carry the terminal state, got %v %v", got, states)
	}

	timedOut := ringingDM(t, f, c, d)
	f.clock.Advance(46 * time.Second) // ringing 45s
	f.svc.scanOnce(ctx)
	if got, states := missedFor(f, timedOut); !sameSet(got, []string{d}) || states[0] != string(call.StateMissed) {
		t.Fatalf("ring timeout: the missed-call notice should go to the callee only, got %v %v", got, states)
	}
}

// No missed-call notice is sent when the callee declines themselves, or when the callee never rang (cancelled before the caller joined the room / busy).
func TestDMNoMissedNoticeWhenRejectedOrNeverRang(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a, b, c, d, e := randHex(t), randHex(t), randHex(t), randHex(t), randHex(t)

	rejected := ringingDM(t, f, a, b)
	if _, be := f.svc.EndCall(ctx, Actor{b, "db"}, rejected); be != nil {
		t.Fatalf("callee reject: %+v", be)
	}

	res, be := f.svc.CreateCall(ctx, Actor{c, "dc"}, ChatTypeDM, d, false, nil) // stays in CALLER_JOINING
	if be != nil {
		t.Fatalf("create: %+v", be)
	}
	if _, be := f.svc.EndCall(ctx, Actor{c, "dc"}, res.Data["callId"].(string)); be != nil {
		t.Fatalf("cancel before ringing: %+v", be)
	}

	// Busy: d is no longer in a call now, so let b take the slot first and then be dialled by e.
	ringingDM(t, f, a, b)
	_, _ = f.svc.CreateCall(ctx, Actor{e, "de"}, ChatTypeDM, b, false, nil)

	if n := len(f.sink.byCmd(CmdMissed)); n != 0 {
		t.Fatalf("decline / not ringing / busy must produce no missed-call notice, got %d", n)
	}
}

// Group: the initiator leaves before the first invitee joins the room -> the whole call ends, and invitees who are still ringing receive a missed-call notice;
// those who accepted and are on their way into the room do not count as missed.
func TestGroupMissedNoticeOnEndForRingingInvitees(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1, m2)
	if _, be := f.svc.AcceptCall(ctx, Actor{m1, "d1"}, callID); be != nil {
		t.Fatalf("m1 accept: %+v", be)
	}
	if _, be := f.svc.EndCall(ctx, Actor{owner, "do"}, callID); be != nil {
		t.Fatalf("owner /end: %+v", be)
	}
	got, states := missedFor(f, callID)
	if !sameSet(got, []string{m2}) || states[0] != string(call.StateEnded) {
		t.Fatalf("the missed-call notice should go to m2 who is still ringing only, got %v %v", got, states)
	}
}

// Group invitation expiry: someone who never answered receives a missed-call notice; someone who accepted but did not join the room in time does not count as missed.
func TestGroupMissedNoticeOnInviteExpiry(t *testing.T) {
	owner, m1, m2, m3 := randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3}})
	ctx := apicontext.New()

	callID := activeGroupWithRinging(t, f, group, owner, m1, m2)
	f.joinedFact(t, callID, m3, "s-m3") // keep two people in the room so that the call does not enter the grace period after expiry
	if _, be := f.svc.AcceptCall(ctx, Actor{m2, "d2"}, callID); be != nil {
		t.Fatalf("m2 accept: %+v", be)
	}

	f.clock.Advance(46 * time.Second) // the 45s ringing of m1 expires; the 20s join deadline of m2 after accepting has also passed
	f.svc.scanOnce(ctx)

	got, _ := missedFor(f, callID)
	if !sameSet(got, []string{m1}) {
		t.Fatalf("the missed-call notice should go to m1 whose ringing timed out only, got %v", got)
	}
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("precondition: the call should still be going on, got %s", c.State)
	}
}

// Delivery layer: the missed-call notice uses the same /pushMessage payload as an incoming call, differing only in an empty voipData and no ringing; extra is the snapshot.
func TestPushMissedNotice(t *testing.T) {
	p, cap := newTestPushServer(t)
	ctx := apicontext.New()

	p.PushMissed(ctx, Delivery{
		Targets: []string{"callee-1"},
		Event: testEvent(CmdMissed, "call-1", 5, map[string]any{
			"callId": "call-1", "chatType": 1, "callerPubkey": "caller-1", "state": "CANCELED",
		}),
	})
	p.PushMissed(ctx, Delivery{
		Targets: []string{"m1", "m2"},
		Event: testEvent(CmdMissed, "call-2", 7, map[string]any{
			"callId": "call-2", "chatType": 2, "groupId": "group-1", "state": "ENDED",
		}),
	})
	if cap.count() != 2 {
		t.Fatalf("1v1 one per person, group one, got %d", cap.count())
	}
	for i, body := range cap.bodies {
		if cap.paths[i] != "/pushMessage" || body["msgType"] != float64(pushMsgTypeCall) ||
			body["voipData"] != "" || body["shouldRing"] != false {
			t.Fatalf("missed-call notice: /pushMessage + msgType=7 + no voipData + no ringing, got %s %v", cap.paths[i], body)
		}
		var extra map[string]any
		if err := json.Unmarshal([]byte(body["extra"].(string)), &extra); err != nil {
			t.Fatalf("extra must be a JSON string: %v", err)
		}
		if extra["callId"] != body["eventId"] || extra["state"] == nil {
			t.Fatalf("extra should be the snapshot itself, got %v", extra)
		}
		for _, legacy := range []string{"roomID", "callType", "version"} {
			if _, ok := extra[legacy]; ok {
				t.Fatalf("extra must not carry the legacy %s field, got %v", legacy, extra)
			}
		}
	}
	dm, grp := cap.bodies[0], cap.bodies[1]
	if dm["chatType"] != float64(pushChatTypeDM) || dm["chatId"] != "callee-1" || cap.pubkeys[0] != "caller-1" {
		t.Fatalf("1v1: chatId=callee, Pubkey header=caller, got %v pubkey=%s", dm, cap.pubkeys[0])
	}
	if grp["chatType"] != float64(pushChatTypeGroup) || grp["chatId"] != "group-1" ||
		grp["groupName"] != pushDisplayName || cap.pubkeys[1] != "pub" {
		t.Fatalf("group: chatId=groupId, groupName non-empty, Pubkey header=service identity, got %v pubkey=%s", grp, cap.pubkeys[1])
	}
	if members, _ := grp["members"].([]any); len(members) != 2 {
		t.Fatalf("the group missed-call notice carries all recipients, got %v", grp["members"])
	}
}
