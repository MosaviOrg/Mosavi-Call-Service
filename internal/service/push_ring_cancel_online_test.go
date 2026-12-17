package service

import (
	"errors"
	"testing"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// ringRoutes is a test double of DeviceRouteSource: pubkey -> Switchboard connections (field -> unused value).
type ringRoutes struct {
	routes map[string]map[string]string
	fail   map[string]bool
}

func (f *ringRoutes) DeviceRoutes(pk string) (map[string]string, error) {
	if f.fail[pk] {
		return nil, errors.New("redis down")
	}
	return f.routes[pk], nil
}

// fakeDevices is a test double of pushDeviceSource (/queryDevices of the push service).
type fakeDevices struct {
	enabled bool
	devs    map[string][]pushDevice
	err     error
	calls   int
}

func (f *fakeDevices) queryDevicesEnabled() bool { return f.enabled }
func (f *fakeDevices) QueryDevices(_ *apicontext.ApiContext, _ []string) (map[string][]pushDevice, error) {
	f.calls++
	return f.devs, f.err
}

func ringCancel(targets ...string) Delivery {
	return Delivery{
		Targets: targets,
		Event:   testEvent(CmdRingCancel, "call-1", 4, map[string]any{"chatType": 1, "state": "CANCELED"}),
	}
}

func operateIDs(t *testing.T, body map[string]any) []string {
	t.Helper()
	raw, ok := body["operateDeviceIDS"].([]any)
	if !ok {
		t.Fatalf("operateDeviceIDS: %v", body["operateDeviceIDS"])
	}
	out := make([]string, 0, len(raw))
	for _, v := range raw {
		out = append(out, v.(string))
	}
	return out
}

// Incoming calls are split by device: online devices (which already received the call over WS) are excluded from the push and only offline devices are pushed; excluded devices are recorded as
// having received this call over WS only, and even if they go offline later the cancel is not pushed to them either (they never received the incoming-call VoIP, and iOS would flash again).
func TestIncomingPushExcludesOnlineDevicesAndCancelSkipsThem(t *testing.T) {
	p, cap := newTestPushServer(t)
	routes := &ringRoutes{routes: map[string]map[string]string{
		"multi": {"AAAA-ipad_2026-10-19T10:00:00.1+00:00": "q1"}, // the iPad is online, the phone is offline
	}}
	p.routes = routes
	p.devices = &fakeDevices{}
	rung := &fakeRung{}
	p.rung = rung

	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"multi", "offline"},
		Event:   testEvent(CmdIncoming, "call-1", 3, map[string]any{"chatType": 1, "callerPubkey": "caller"}),
	}, []string{"multi", "offline"})
	if cap.count() != 2 {
		t.Fatalf("a person who is online must also be pushed (they still have an offline device), got %d", cap.count())
	}
	for _, body := range cap.bodies {
		switch body["chatId"] {
		case "multi":
			if body["pushVoipTarget"] != pushTargetOtherDevice {
				t.Fatalf("online devices should be excluded through otherDevice, got %v", body["pushVoipTarget"])
			}
			if ids := operateIDs(t, body); len(ids) != 1 || ids[0] != "aaaa-ipad" {
				t.Fatalf("the excluded one should be the online iPad, got %v", ids)
			}
		case "offline":
			if body["pushVoipTarget"] != pushTargetAllDevice {
				t.Fatalf("a person with no online device gets a push to all devices, got %v", body["pushVoipTarget"])
			}
		}
	}
	if ws := rung.wsOnly["call-1"]; len(ws) != 1 || ws[0] != "aaaa-ipad" {
		t.Fatalf("the online iPad should be recorded as having received the call over WS only, got %v", ws)
	}

	// The iPad goes offline afterwards: the cancel still excludes it and pushes only to the phone
	routes.routes = nil
	before := cap.count()
	p.PushRingCancel(apicontext.New(), ringCancel("multi"))
	if cap.count()-before != 1 {
		t.Fatalf("want 1 cancel push, got %d", cap.count()-before)
	}
	if ids := operateIDs(t, cap.bodies[len(cap.bodies)-1]); len(ids) != 1 || ids[0] != "aaaa-ipad" {
		t.Fatalf("the iPad that received the call over WS only must not get the cancel either, got %v", ids)
	}
}

// An incoming call hands all recipients to the push layer (an online person may also have offline devices), while other events wake only offline people.
func TestWakeTargetsIncomingPassesAll(t *testing.T) {
	d := Delivery{Targets: []string{"a", "b"}, Event: Event{Cmd: CmdIncoming}}
	if got := wakeTargets(d, []string{"b"}); !sameSet(got, []string{"a", "b"}) {
		t.Fatalf("an incoming call should hand over all recipients, got %v", got)
	}
	d.Event.Cmd = CmdGroupBanner
	if got := wakeTargets(d, []string{"b"}); !sameSet(got, []string{"b"}) {
		t.Fatalf("other events wake only offline people, got %v", got)
	}
}

// Observed: a device that is already connected over WS after being woken by VoIP wraps up through call.end, and the cancel VoIP is no longer pushed to it.
func TestRingCancelExcludesOnlineDevices(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.routes = &ringRoutes{routes: map[string]map[string]string{
		"callee": {
			"AAAA-iphone15_2026-10-07T10:18:00.1+00:00": "q1",
			"aaaa-iphone15_2026-10-07T10:18:05.2+00:00": "q1", // two connections of the same device count as one device
		},
	}}
	p.devices = &fakeDevices{} // /queryDevices not configured: push only by the exclusion list and leave filtering to the Moss side
	p.PushRingCancel(apicontext.New(), ringCancel("callee"))

	if cap.count() != 1 {
		t.Fatalf("want 1 push, got %d", cap.count())
	}
	body := cap.bodies[0]
	if body["pushVoipTarget"] != pushTargetOtherDevice {
		t.Fatalf("online devices should be excluded through otherDevice, got %v", body["pushVoipTarget"])
	}
	if ids := operateIDs(t, body); len(ids) != 1 || ids[0] != "aaaa-iphone15" {
		t.Fatalf("operateDeviceIDS should be the online devices with the suffix removed and de-duplicated, got %v", ids)
	}
}

// All VoIP devices registered by the recipient are online: nothing is sent to that person.
func TestRingCancelSkipsWhenAllVoipDevicesOnline(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.routes = &ringRoutes{routes: map[string]map[string]string{
		"callee": {"dev-a_2026-10-07T10:18:00Z": "q1"},
	}}
	devs := &fakeDevices{enabled: true, devs: map[string][]pushDevice{
		"callee": {
			{DeviceID: "DEV-A", TokenTypes: []string{"apns", "voip"}},
			{DeviceID: "dev-android", TokenTypes: []string{"fcm"}}, // the cancel is not sent over FCM and does not affect the decision
		},
	}}
	p.devices = devs
	p.PushRingCancel(apicontext.New(), ringCancel("callee"))
	if devs.calls != 1 {
		t.Fatalf("when there is an online device /queryDevices should be queried once, got %d", devs.calls)
	}
	if cap.count() != 0 {
		t.Fatalf("no cancel should be pushed when all VoIP devices are online, got %d", cap.count())
	}
}

// Offline VoIP devices remain: push as usual, with the exclusion list = accepting device first + online devices; a VoIP token without a deviceID cannot be excluded, and the person must not be skipped as a whole.
func TestRingCancelPushesRemainingOfflineDevices(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.routes = &ringRoutes{routes: map[string]map[string]string{
		"callee":  {"dev-a_2026-10-07T10:18:00Z": "q1", "dev-b_2026-10-07T10:18:01Z": "q2"},
		"callee2": {"dev-x_2026-10-07T10:18:00Z": "q1"},
	}}
	p.devices = &fakeDevices{enabled: true, devs: map[string][]pushDevice{
		"callee":  {{DeviceID: "dev-a", TokenTypes: []string{"voip"}}, {DeviceID: "dev-c", TokenTypes: []string{"voip"}}},
		"callee2": {{DeviceID: "dev-x", TokenTypes: []string{"voip"}}, {DeviceID: "", TokenTypes: []string{"voip"}}},
	}}
	d := ringCancel("callee", "callee2")
	d.ExcludeDeviceID = "dev-b_2026-10-07T10:18:01Z"
	p.PushRingCancel(apicontext.New(), d)

	if cap.count() != 2 {
		t.Fatalf("both still have offline VoIP devices, one push each, got %d", cap.count())
	}
	if ids := operateIDs(t, cap.bodies[0]); len(ids) != 2 || ids[0] != "dev-b" || ids[1] != "dev-a" {
		t.Fatalf("callee: accepting device first, online devices merged and de-duplicated, got %v", ids)
	}
	if ids := operateIDs(t, cap.bodies[1]); len(ids) != 2 || ids[0] != "dev-b" || ids[1] != "dev-x" {
		t.Fatalf("callee2: got %v", ids)
	}
}

// The route query fails: keep the original behaviour and push as usual (excluding only the accepting / declining device); people who are not online get allDevice as usual.
func TestRingCancelRouteLookupFailureKeepsOldBehavior(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.routes = &ringRoutes{
		routes: map[string]map[string]string{"offline": {}},
		fail:   map[string]bool{"broken": true},
	}
	devs := &fakeDevices{enabled: true}
	p.devices = devs
	p.PushRingCancel(apicontext.New(), ringCancel("broken", "offline"))

	if cap.count() != 2 {
		t.Fatalf("want 2 pushes, got %d", cap.count())
	}
	for i, b := range cap.bodies {
		if b["pushVoipTarget"] != pushTargetAllDevice || len(operateIDs(t, b)) != 0 {
			t.Fatalf("push %d: should be allDevice with no exclusion, got %v %v", i, b["pushVoipTarget"], b["operateDeviceIDS"])
		}
	}
	if devs.calls != 0 {
		t.Fatalf("a person with no online device need not query /queryDevices, got %d", devs.calls)
	}
}

// /queryDevices fails: the person is not skipped as a whole, and the push still goes out excluding online devices (if no token is left after filtering on the Moss side nothing is sent).
func TestRingCancelQueryDevicesFailureStillPushesWithExclusion(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.routes = &ringRoutes{routes: map[string]map[string]string{"callee": {"dev-a_t": "q1"}}}
	p.devices = &fakeDevices{enabled: true, err: errors.New("503")}
	p.PushRingCancel(apicontext.New(), ringCancel("callee"))
	if cap.count() != 1 {
		t.Fatalf("want 1 push, got %d", cap.count())
	}
	if ids := operateIDs(t, cap.bodies[0]); len(ids) != 1 || ids[0] != "dev-a" {
		t.Fatalf("got %v", ids)
	}
}

// Group: one payload, members without the people skipped as a whole, and operateDeviceIDS is the union of the exclusion lists of the others.
func TestRingCancelGroupMergesExclusions(t *testing.T) {
	p, cap := newTestPushServer(t)
	p.routes = &ringRoutes{routes: map[string]map[string]string{
		"m1": {"dev-1_t": "q"},
		"m2": {"dev-2_t": "q"},
		"m3": {},
	}}
	p.devices = &fakeDevices{enabled: true, devs: map[string][]pushDevice{
		"m1": {{DeviceID: "dev-1", TokenTypes: []string{"voip"}}},                                                     // all online -> skipped
		"m2": {{DeviceID: "dev-2", TokenTypes: []string{"voip"}}, {DeviceID: "dev-2b", TokenTypes: []string{"voip"}}}, // still has an offline one
	}}
	p.PushRingCancel(apicontext.New(), Delivery{
		Targets: []string{"m1", "m2", "m3"},
		Event:   testEvent(CmdRingCancel, "call-1", 9, map[string]any{"chatType": 2, "groupId": "g1", "state": "ENDED"}),
	})
	if cap.count() != 1 {
		t.Fatalf("a group cancel is one payload, got %d", cap.count())
	}
	body := cap.bodies[0]
	members, _ := body["members"].([]any)
	if len(members) != 2 || members[0] != "m2" || members[1] != "m3" {
		t.Fatalf("members should not include m1 who is fully online, got %v", members)
	}
	if ids := operateIDs(t, body); len(ids) != 1 || ids[0] != "dev-2" {
		t.Fatalf("operateDeviceIDS should contain only the online devices of actual recipients, got %v", ids)
	}
	if body["pushVoipTarget"] != pushTargetOtherDevice {
		t.Fatalf("got %v", body["pushVoipTarget"])
	}
}
