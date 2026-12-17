package service

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

type capturedPush struct {
	mu      sync.Mutex
	paths   []string
	bodies  []map[string]any
	pubkeys []string // the Pubkey request header (Moss takes it as the message initiator)
}

func (c *capturedPush) add(path, pubkey string, body map[string]any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.paths = append(c.paths, path)
	c.pubkeys = append(c.pubkeys, pubkey)
	c.bodies = append(c.bodies, body)
}

func (c *capturedPush) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.bodies)
}

func newTestPushServer(t *testing.T) (*PushServer, *capturedPush) {
	t.Helper()
	cap := &capturedPush{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		cap.add(r.URL.Path, r.Header.Get("Pubkey"), body)
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok","data":null}`))
	}))
	t.Cleanup(srv.Close)

	cfg := config.Env{}
	cfg.Moss = config.Moss{
		PushServiceBaseUrl: srv.URL,
		PushMessagePath:    "/pushMessage",
		PushCancelVoipPath: "/cancelCall",
		ApiRequestPubkey:   "pub",
		// A 32-byte hex private key used for Schnorr signing.
		ApiRequestPrikey: "ae6d18900e8b61e6132dd14bed2a05d8b818ca3ea9d519bf42c2638cfb0583bf",
		ApiRequestToken:  "tok",
	}
	return NewPushServer(cfg, nil, nil), cap
}

func pushVoip(t *testing.T, body map[string]any) pushVoipData {
	t.Helper()
	var v pushVoipData
	if err := json.Unmarshal([]byte(body["voipData"].(string)), &v); err != nil {
		t.Fatalf("voipData must be a valid JSON string: %v", err)
	}
	return v
}

// testEvent builds the event envelope directly: the push layer cares only about cmd and the chatType in the payload,
// and there is no need to build a whole call in the push tests for it.
func testEvent(cmd, callID string, ver int64, data map[string]any) Event {
	return Event{CallID: callID, StateVersion: ver, Cmd: cmd, OccurredAt: 1000, Data: data}
}

// A 1v1 incoming call goes through /pushMessage (the only ringing pipeline of Moss: msgType=7 + voipData -> voip-q):
// one is sent per offline target, with the chatId being the **recipient** pubkey (Moss locates the receiver by it),
// and the Pubkey header being the caller (Moss uses it for the mute decision and writes it into the chatId of the client payload).
func TestPushIncomingWakesEachTarget(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"callee-1", "callee-2"},
		Event: testEvent(CmdIncoming, "call-1", 3, map[string]any{
			"chatType": 1, "callerPubkey": "caller-1", "isVideo": true,
		}),
	}, []string{"callee-1", "callee-2"})

	if cap.count() != 2 {
		t.Fatalf("one should be sent per offline target, got %d", cap.count())
	}
	for i, body := range cap.bodies {
		if cap.paths[i] != "/pushMessage" {
			t.Fatalf("an incoming call must go through /pushMessage (/cancelCall is only the cancel pipeline), got %q", cap.paths[i])
		}
		if cap.pubkeys[i] != "caller-1" {
			t.Fatalf("the Pubkey header must be the caller (mute decision + conversation location), got %q", cap.pubkeys[i])
		}
		if body["shouldRing"] != true {
			t.Fatal("an incoming call must have shouldRing=true, otherwise the callee does not ring")
		}
		if body["chatType"] != float64(pushChatTypeDM) {
			t.Fatalf("the chatType of /pushMessage is the conversation type 1, got %v", body["chatType"])
		}
		if body["eventId"] != "call-1" {
			t.Fatalf("eventId should be the callId, got %v", body["eventId"])
		}
		v := pushVoip(t, body)
		if v.Type != pushVoipTypeInitiated {
			t.Fatalf("voipData.type: want %q (the only ringing value implemented across the whole chain), got %q", pushVoipTypeInitiated, v.Type)
		}
		if v.UUID != "call-1" {
			t.Fatalf("voipData.uuid must be the callId (used directly by CallKit), got %q", v.UUID)
		}
		if v.Handle != "caller-1" {
			t.Fatalf("the handle of 1v1 should be the caller pubkey, got %q", v.Handle)
		}
	}
	if cap.bodies[0]["chatId"] != "callee-1" || cap.bodies[1]["chatId"] != "callee-2" {
		t.Fatalf("the chatId of a DM must be the recipient pubkey: %v / %v",
			cap.bodies[0]["chatId"], cap.bodies[1]["chatId"])
	}
}

// Stop ringing: goes through /cancelCall with shouldRing=false and type=CALL_CANCEL (the existing contract of the voip_cancel pipeline),
// otherwise offline devices would ring once more or not recognize the type at all.
func TestPushDismissedCancels(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.PushRingCancel(apicontext.New(), Delivery{
		Targets: []string{"callee-1"},
		Event:   testEvent(CmdRingCancel, "call-1", 4, map[string]any{"chatType": 1, "state": "CANCELED"}),
	})

	if cap.count() != 1 {
		t.Fatalf("want 1 push, got %d", cap.count())
	}
	if cap.paths[0] != "/cancelCall" {
		t.Fatalf("the cancel must go through /cancelCall, got %q", cap.paths[0])
	}
	body := cap.bodies[0]
	if body["shouldRing"] != false {
		t.Fatal("the cancel must have shouldRing=false")
	}
	if body["chatType"] != float64(pushChatTypeVoipCancel) {
		t.Fatalf("the outer chatType of /cancelCall is the channel marker 4, got %v", body["chatType"])
	}
	if v := pushVoip(t, body); v.Type != pushVoipTypeCancel {
		t.Fatalf("voipData.type: want %q, got %q", pushVoipTypeCancel, v.Type)
	}
	if body["pushVoipTarget"] != pushTargetAllDevice {
		t.Fatalf("with no excluded device it should be sent to all devices, got %v", body["pushVoipTarget"])
	}
}

// The cancel push goes only to people who are "still ringing" (given precisely by CmdRingCancel), regardless of online status; an ordinary call.end no longer pushes a cancel by offline status
// because pushing to an iOS device that already declined / accepted would bring the incoming-call UI up again (PushKit requires every VoIP push to be reported to CallKit).
func TestEndNeverPushesCancelByOffline(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"caller", "callee"},
		Event:   testEvent(CmdEnd, "call-1", 6, map[string]any{"chatType": 1, "state": call.StateEnded}),
	}, []string{"caller", "callee"})
	if cap.count() != 0 {
		t.Fatalf("call.end must not send a cancel by offline status, got %d", cap.count())
	}
}

func TestRingCancelPushesGivenTargetsRegardlessOfOnline(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.PushRingCancel(apicontext.New(), Delivery{
		Targets: []string{"callee"},
		Event:   testEvent(CmdRingCancel, "call-1", 4, map[string]any{"chatType": 1, "state": call.StateCanceled, "callerPubkey": "caller"}),
	})
	if cap.count() != 1 || cap.paths[0] != "/cancelCall" {
		t.Fatalf("the cancel should go through /cancelCall as one request, got %d %v", cap.count(), cap.paths)
	}
	if v := pushVoip(t, cap.bodies[0]); v.Type != pushVoipTypeCancel {
		t.Fatalf("voipData.type: want %q, got %q", pushVoipTypeCancel, v.Type)
	}
	p.PushRingCancel(apicontext.New(), Delivery{Event: testEvent(CmdRingCancel, "call-1", 4, nil)})
	if cap.count() != 1 {
		t.Fatal("nothing is pushed when nobody is ringing")
	}
}

// addDMEnd: the cancel is sent only if the state before the transition was RINGING; caller cancel / timeout -> all callee devices; callee declines -> the other devices (excluding the declining device);
// nothing is pushed when the declining device is unknown; an ending after connection pushes nothing.
func TestDMEndRingCancelTargets(t *testing.T) {
	rc := func(p pending) []Delivery {
		var out []Delivery
		for _, d := range p.items {
			if d.Event.Cmd == CmdRingCancel {
				out = append(out, d)
			}
		}
		return out
	}
	ringing := &call.Call{CallID: "c1", CallerPubkey: "caller", CalleePubkey: "callee", State: call.StateRinging}

	var p1 pending
	addDMEnd(&p1, ringing, call.StateCanceled, 4, 1000, "caller-dev")
	if got := rc(p1); len(got) != 1 || got[0].Targets[0] != "callee" || len(got[0].Targets) != 1 || got[0].ExcludeDeviceID != "" {
		t.Fatalf("caller cancel: all callee devices, got %+v", got)
	}
	var p2 pending
	addDMEnd(&p2, ringing, call.StateMissed, 4, 1000, "")
	if got := rc(p2); len(got) != 1 || got[0].Targets[0] != "callee" {
		t.Fatalf("ring timeout: the callee, got %+v", got)
	}
	var p3 pending
	addDMEnd(&p3, ringing, call.StateRejected, 4, 1000, "callee-dev-A")
	if got := rc(p3); len(got) != 1 || got[0].Targets[0] != "callee" || got[0].ExcludeDeviceID != "callee-dev-A" {
		t.Fatalf("callee declines: the other devices (excluding the declining device), got %+v", got)
	}
	var p4 pending
	addDMEnd(&p4, ringing, call.StateRejected, 4, 1000, "")
	if got := rc(p4); len(got) != 0 {
		t.Fatalf("declining device unknown: not pushed, got %+v", got)
	}
	connected := &call.Call{CallID: "c1", CallerPubkey: "caller", CalleePubkey: "callee", State: call.StateConnected}
	var p5 pending
	addDMEnd(&p5, connected, call.StateEnded, 6, 1000, "callee-dev-A")
	if got := rc(p5); len(got) != 0 {
		t.Fatalf("an ending after connection: not pushed, got %+v", got)
	}
}

// "The person's other devices": expressed with otherDevice + operateDeviceIDS in the existing format, and the device ID must have the
// connection time suffix removed: the Switchboard connection field is <uuid>_<time>, while the push side needs the bare UUID.
func TestPushExcludeDeviceUsesOtherDeviceTarget(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.PushRingCancel(apicontext.New(), Delivery{
		Targets:         []string{"callee-1"},
		ExcludeDeviceID: "dev-uuid_2026-08-21T10:00:00.000+09:00",
		Event:           testEvent(CmdRingCancel, "call-1", 5, map[string]any{"chatType": 1, "state": "ANSWERED"}),
	})

	body := cap.bodies[0]
	if body["pushVoipTarget"] != pushTargetOtherDevice {
		t.Fatalf("want %q, got %v", pushTargetOtherDevice, body["pushVoipTarget"])
	}
	ids, ok := body["operateDeviceIDS"].([]any)
	if !ok || len(ids) != 1 {
		t.Fatalf("operateDeviceIDS: %v", body["operateDeviceIDS"])
	}
	if ids[0] != "dev-uuid" {
		t.Fatalf("the device ID must have the connection time suffix removed: want dev-uuid, got %v", ids[0])
	}
}

// Group invitation: /pushMessage is one message carrying the members list (the Moss group worker delivers it
// in buckets by VoIP / ordinary token), chatId = groupId, and groupName must be non-empty (the Moss side silently skips it when empty),
// and the Pubkey header is the inviter.
func TestPushGroupIncomingSendsOneMessage(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"m1", "m2"},
		Event: testEvent(CmdIncoming, "call-1", 2, map[string]any{
			"chatType": 2,
			"groupId":  "group-1", "inviterPubkey": "inviter-1", "callerPubkey": "caller-1",
		}),
	}, []string{"m1", "m2"})

	if cap.count() != 1 {
		t.Fatalf("a group push should be combined into one message carrying members, got %d", cap.count())
	}
	if cap.paths[0] != "/pushMessage" {
		t.Fatalf("a group incoming call must go through /pushMessage, got %q", cap.paths[0])
	}
	if cap.pubkeys[0] != "inviter-1" {
		t.Fatalf("the Pubkey header should be the inviter, got %q", cap.pubkeys[0])
	}
	body := cap.bodies[0]
	if body["chatId"] != "group-1" {
		t.Fatalf("the group chatId should be the groupId, got %v", body["chatId"])
	}
	if body["chatType"] != float64(pushChatTypeGroup) {
		t.Fatalf("the group conversation type should be 2, got %v", body["chatType"])
	}
	if body["groupName"] != pushDisplayName {
		t.Fatalf("groupName must be non-empty (the Moss side silently skips the push when it is empty), got %v", body["groupName"])
	}
	members, ok := body["members"].([]any)
	if !ok || len(members) != 2 {
		t.Fatalf("members: %v", body["members"])
	}
	if v := pushVoip(t, body); v.Handle != "group-1" {
		t.Fatalf("the handle of a group should be the groupId, got %q", v.Handle)
	}
}

// The banner has "non-disturbing" semantics and must never wake offline devices.
func TestPushBannerNeverWakes(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"m1"},
		Event:   testEvent(CmdGroupBanner, "call-1", 2, map[string]any{"chatType": 2, "groupId": "group-1"}),
	}, []string{"m1"})

	if cap.count() != 0 {
		t.Fatalf("a banner must not trigger offline wake-up, got %d pushes", cap.count())
	}
}

// It must not panic when push is not configured and only warns (local development and environments that are not wired).
func TestPushNotConfiguredIsSafe(t *testing.T) {
	p := NewPushServer(config.Env{}, nil, nil)
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"callee-1"},
		Event:   testEvent(CmdIncoming, "call-1", 1, map[string]any{"chatType": 1}),
	}, []string{"callee-1"})
}

// The business payload CallSnapshot goes through extra (a JSON string): the request structs of both Moss controllers have
// no data field and an object would be dropped at the entry; extra is the only string channel passed through unchanged along the whole chain.
// The structure the client obtains after parsing extra
// is field by field identical to the WS event data and the active snapshot entry.
func TestPushExtraCarriesSnapshotString(t *testing.T) {
	p, cap := newTestPushServer(t)
	data := map[string]any{
		"callId": "call-1", "chatType": 1, "state": "RINGING",
		"stateVersion": 3, "callerPubkey": "caller-1", "isVideo": true,
	}
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"callee-1"},
		Event:   testEvent(CmdIncoming, "call-1", 3, data),
	}, []string{"callee-1"})

	if cap.count() != 1 {
		t.Fatalf("want 1 push, got %d", cap.count())
	}
	if _, ok := cap.bodies[0]["data"]; ok {
		t.Fatal("Moss does not recognize a data field and it must not be sent (the payload goes through extra)")
	}
	raw, ok := cap.bodies[0]["extra"].(string)
	if !ok {
		t.Fatalf("extra must be a JSON string, got %#v", cap.bodies[0]["extra"])
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("extra failed to parse: %v", err)
	}
	if payload["callId"] != "call-1" || payload["state"] != "RINGING" {
		t.Fatalf("extra should equal the event payload field by field, got %+v", payload)
	}
	if payload["chatType"] != float64(1) {
		t.Fatalf("extra.chatType should be the conversation type 1, got %#v", payload["chatType"])
	}
}

// fakeRung is an in-memory implementation of VoipRungStore; failFilter simulates a Redis read failure.
type fakeRung struct {
	marked     map[string][]string
	wsOnly     map[string][]string
	awake      map[string][]string
	failFilter bool
	failAwake  bool
}

func (f *fakeRung) MarkAwake(callID string, ids []string) error {
	if f.failAwake {
		return errors.New("redis down")
	}
	if f.awake == nil {
		f.awake = map[string][]string{}
	}
	f.awake[callID] = mergeDeviceIDs(f.awake[callID], ids)
	return nil
}

func (f *fakeRung) Awake(callID string) ([]string, error) {
	if f.failAwake {
		return nil, errors.New("redis down")
	}
	return f.awake[callID], nil
}

func (f *fakeRung) MarkWSOnly(callID string, ids []string) error {
	if f.wsOnly == nil {
		f.wsOnly = map[string][]string{}
	}
	f.wsOnly[callID] = mergeDeviceIDs(f.wsOnly[callID], ids)
	return nil
}

func (f *fakeRung) WSOnly(callID string) ([]string, error) { return f.wsOnly[callID], nil }

func (f *fakeRung) Mark(callID string, pks []string) error {
	if f.marked == nil {
		f.marked = map[string][]string{}
	}
	f.marked[callID] = append(f.marked[callID], pks...)
	return nil
}

func (f *fakeRung) Filter(callID string, pks []string) ([]string, error) {
	if f.failFilter {
		return nil, errors.New("redis down")
	}
	return intersectKeepOrder(pks, f.marked[callID]), nil
}

// The cancel is pushed only to people who "received the incoming-call VoIP of this call"; people who were online at the incoming call (ringing over WS) are not pushed and are wrapped up by the WS call.end.
func TestRingCancelOnlyToVoipRung(t *testing.T) {
	p, cap := newTestPushServer(t)
	rung := &fakeRung{}
	p.rung = rung
	// Incoming call: only the offline callee-1 receives Push-001 and is recorded after it is accepted
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"callee-1"},
		Event:   testEvent(CmdIncoming, "call-1", 3, map[string]any{"chatType": 1, "callerPubkey": "caller"}),
	}, []string{"callee-1"})
	if got := rung.marked["call-1"]; len(got) != 1 || got[0] != "callee-1" {
		t.Fatalf("the recipient should be recorded after the incoming-call VoIP is accepted, got %v", got)
	}
	before := cap.count()
	// End: the ringing people given by the sender are callee-1 and callee-2 (the latter was online at the incoming call and rang over WS only)
	p.PushRingCancel(apicontext.New(), Delivery{
		Targets: []string{"callee-2", "callee-1"},
		Event:   testEvent(CmdRingCancel, "call-1", 4, map[string]any{"chatType": 1, "state": "CANCELED"}),
	})
	if cap.count()-before != 1 || cap.bodies[len(cap.bodies)-1]["chatId"] != "callee-1" {
		t.Fatalf("only callee-1, who received the VoIP, should be pushed, got %d pushes", cap.count()-before)
	}
	// A call for which nobody received a VoIP: not pushed
	before = cap.count()
	p.PushRingCancel(apicontext.New(), Delivery{
		Targets: []string{"callee-2"},
		Event:   testEvent(CmdRingCancel, "call-2", 4, map[string]any{"chatType": 1, "state": "CANCELED"}),
	})
	if cap.count() != before {
		t.Fatal("a call for which no incoming-call VoIP was sent must not push a cancel")
	}
	// Record read failure: not pushed (better to rely on the client to wrap up than to bring up a device that never rang)
	rung.failFilter = true
	p.PushRingCancel(apicontext.New(), Delivery{
		Targets: []string{"callee-1"},
		Event:   testEvent(CmdRingCancel, "call-1", 5, map[string]any{"chatType": 1, "state": "CANCELED"}),
	})
	if cap.count() != before {
		t.Fatal("nothing is pushed when the record read fails")
	}
}

// An incoming call that the push-api did not accept (non-200 / business code failure) is not recorded as having rung.
func TestIncomingNotMarkedWhenPushRejected(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	p, _ := newTestPushServer(t)
	p.config.Moss.PushServiceBaseUrl = srv.URL
	rung := &fakeRung{}
	p.rung = rung
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"callee-1"},
		Event:   testEvent(CmdIncoming, "call-1", 3, map[string]any{"chatType": 1, "callerPubkey": "caller"}),
	}, []string{"callee-1"})
	if len(rung.marked["call-1"]) != 0 {
		t.Fatalf("a 503 must not be recorded as having rung, got %v", rung.marked["call-1"])
	}
}

func TestIntersectKeepOrder(t *testing.T) {
	got := intersectKeepOrder([]string{"c", "a", "b"}, []string{"b", "c"})
	if len(got) != 2 || got[0] != "c" || got[1] != "b" {
		t.Fatalf("got %v", got)
	}
}

// The path of the incoming-call (Push-001) and missed-call (Push-003) notifications: with PushInternalMessagePath configured they go to the
// server-side entry point of the push service with an unchanged body; without it PushMessagePath is used.
// The cancel (Push-002) always uses PushCancelVoipPath and is not affected.
func TestPushMessagePathPrefersInternal(t *testing.T) {
	for _, tc := range []struct {
		name, internal, want string
	}{
		{"not configured: public path", "", "/pushMessage"},
		{"whitespace only: public path", "  ", "/pushMessage"},
		{"configured: server-side entry point", "/internal/pushMessage", "/internal/pushMessage"},
	} {
		p, cap := newTestPushServer(t)
		p.config.Moss.PushInternalMessagePath = tc.internal
		ctx := apicontext.New()
		p.WakeOffline(ctx, Delivery{
			Targets: []string{"callee-5"},
			Event:   testEvent(CmdIncoming, "call-p5", 1, map[string]any{"chatType": 1, "callerPubkey": "caller-5"}),
		}, []string{"callee-5"})
		p.PushMissed(ctx, Delivery{
			Targets: []string{"callee-5"},
			Event:   testEvent(CmdMissed, "call-p5", 2, map[string]any{"chatType": 1, "callerPubkey": "caller-5"}),
		})
		p.PushMissed(ctx, Delivery{
			Targets: []string{"member-5"},
			Event:   testEvent(CmdMissed, "call-p6", 2, map[string]any{"chatType": 2, "groupId": "group-5", "inviterPubkey": "caller-5"}),
		})
		if cap.count() != 3 {
			t.Fatalf("%s: want 1 incoming + 1 DM missed + 1 group missed, got %d", tc.name, cap.count())
		}
		for i, path := range cap.paths {
			if path != tc.want {
				t.Errorf("%s: post #%d path=%q want %q", tc.name, i, path, tc.want)
			}
		}
		if cap.bodies[1]["shouldRing"] != false || cap.bodies[1]["voipData"] != "" || cap.bodies[1]["content"] != "" {
			t.Errorf("%s: the missed-call body should be unchanged (shouldRing=false, no voipData, no content), got %v", tc.name, cap.bodies[1])
		}
	}
}
