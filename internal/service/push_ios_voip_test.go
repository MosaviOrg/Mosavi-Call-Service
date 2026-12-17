package service

import (
	"errors"
	"testing"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// fakeUAs is a test double of deviceUASource: pubkey -> connection field -> UA.
type fakeUAs map[string]map[string]string

func (f fakeUAs) DeviceUserAgents(pk string) map[string]string { return f[pk] }

const (
	uaRNiOS      = "Version/2.0.0 Build/895 OS/ios OSVersion/26.1 Device/iPhone15,2 AppName/Mosavi Environment/prod isForeground/0"
	uaNativeiOS  = "Version/1.9.4 Build/300 OS/ios OSVersion/18.6 Device/iPhone14,6 AppName/Mosavi"
	uaRNAndroid  = "Version/2.0.0 Build/116 OS/android OSVersion/34 Device/Pixel8 AppName/Mosavi"
	fieldIPhone  = "IPHONE-1_2026-11-16T10:00:00.1+00:00"
	fieldIPhone2 = "iphone-2_2026-11-16T10:00:00.2+00:00"
	fieldPixel   = "pixel-1_2026-11-16T10:00:00.3+00:00"
	fieldNoUA    = "noua-1_2026-11-16T10:00:00.4+00:00"
)

func incomingDM(targets ...string) Delivery {
	return Delivery{
		Targets: targets,
		Event:   testEvent(CmdIncoming, "call-1", 3, map[string]any{"chatType": 1, "callerPubkey": "caller"}),
	}
}

// iosFixture: callee has an online iPhone (RN) + Pixel (Android); callee2 has an online iPhone (native 1.9.4).
func iosFixture(t *testing.T, on bool) (*PushServer, *capturedPush, *fakeRung) {
	t.Helper()
	p, cap := newTestPushServer(t)
	p.config.Moss.PushIOSAlwaysVoip = on
	p.routes = &ringRoutes{routes: map[string]map[string]string{
		"callee":  {fieldIPhone: "", fieldPixel: ""},
		"callee2": {fieldIPhone2: ""},
	}}
	p.uas = fakeUAs{
		"callee":  {fieldIPhone: uaRNiOS, fieldPixel: uaRNAndroid},
		"callee2": {fieldIPhone2: uaNativeiOS},
	}
	p.devices = &fakeDevices{}
	rung := &fakeRung{}
	p.rung = rung
	return p, cap, rung
}

func bodyFor(t *testing.T, cap *capturedPush, chatID string) map[string]any {
	t.Helper()
	for _, b := range cap.bodies {
		if b["chatId"] == chatID {
			return b
		}
	}
	t.Fatalf("no push for %s", chatID)
	return nil
}

// Switch off (default): exactly the same as the existing behaviour: online devices are excluded regardless of platform, recorded as ws-only, and the cancel is not pushed to them either.
func TestIOSAlwaysVoipOffKeepsCurrentBehavior(t *testing.T) {
	p, cap, rung := iosFixture(t, false)
	p.WakeOffline(apicontext.New(), incomingDM("callee", "callee2"), []string{"callee", "callee2"})

	if ids := operateIDs(t, bodyFor(t, cap, "callee")); !sameSet(ids, []string{"iphone-1", "pixel-1"}) {
		t.Fatalf("off: the online iPhone and Pixel should both be excluded, got %v", ids)
	}
	if b := bodyFor(t, cap, "callee2"); b["pushVoipTarget"] != pushTargetOtherDevice || !sameSet(operateIDs(t, b), []string{"iphone-2"}) {
		t.Fatalf("off: the online iPhone of callee2 should be excluded, got %v %v", b["pushVoipTarget"], b["operateDeviceIDS"])
	}
	if ws := rung.wsOnly["call-1"]; !sameSet(ws, []string{"iphone-1", "pixel-1", "iphone-2"}) {
		t.Fatalf("off: all online devices are recorded as ws-only, got %v", ws)
	}

	// ws-only is recorded per call (device IDs are unique per device), and the exclusion list of the cancel is the union of it and the devices online right now, as in the existing behaviour.
	before := cap.count()
	p.PushRingCancel(apicontext.New(), ringCancel("callee", "callee2"))
	for _, b := range cap.bodies[before:] {
		if !sameSet(operateIDs(t, b), []string{"iphone-1", "pixel-1", "iphone-2"}) {
			t.Fatalf("off: the cancel should exclude all devices that were online at the incoming call, got %v", b["operateDeviceIDS"])
		}
	}
}

// Switch on: online iOS (RN and native) also gets VoIP and is not recorded as ws-only; Android is still excluded; the cancel is sent to iOS as well (paired), and Android is still excluded.
func TestIOSAlwaysVoipOnIncludesOnlineIOSAndPairsCancel(t *testing.T) {
	p, cap, rung := iosFixture(t, true)
	p.WakeOffline(apicontext.New(), incomingDM("callee", "callee2"), []string{"callee", "callee2"})

	if b := bodyFor(t, cap, "callee"); b["pushVoipTarget"] != pushTargetOtherDevice || !sameSet(operateIDs(t, b), []string{"pixel-1"}) {
		t.Fatalf("on: only the online Android is excluded, got %v %v", b["pushVoipTarget"], b["operateDeviceIDS"])
	}
	if b := bodyFor(t, cap, "callee2"); b["pushVoipTarget"] != pushTargetAllDevice || len(operateIDs(t, b)) != 0 {
		t.Fatalf("on: a person with only an online iOS gets a push to all devices, got %v %v", b["pushVoipTarget"], b["operateDeviceIDS"])
	}
	if ws := rung.wsOnly["call-1"]; !sameSet(ws, []string{"pixel-1"}) {
		t.Fatalf("on: only Android is recorded as ws-only, got %v", ws)
	}
	if !sameSet(rung.marked["call-1"], []string{"callee", "callee2"}) {
		t.Fatalf("both received the incoming-call VoIP, got %v", rung.marked["call-1"])
	}

	before := cap.count()
	p.PushRingCancel(apicontext.New(), ringCancel("callee", "callee2"))
	if cap.count()-before != 2 {
		t.Fatalf("on: both should receive the cancel, got %d", cap.count()-before)
	}
	for _, b := range cap.bodies[before:] {
		if b["chatId"] == "callee" && !sameSet(operateIDs(t, b), []string{"pixel-1"}) {
			t.Fatalf("on: the cancel excludes only Android, got %v", b["operateDeviceIDS"])
		}
		// The exclusion list of callee2 contains only the Pixel of callee (ws-only is recorded per call), not its own online iPhone.
		if b["chatId"] == "callee2" && !sameSet(operateIDs(t, b), []string{"pixel-1"}) {
			t.Fatalf("on: online iOS also receives the cancel, got %v %v", b["pushVoipTarget"], b["operateDeviceIDS"])
		}
	}
}

// Switch on and the accepting device is an online iPhone: the cancel still excludes the accepting device (ExcludeDeviceID) and is pushed only to the other iOS devices.
func TestIOSAlwaysVoipOnCancelStillExcludesAnsweringDevice(t *testing.T) {
	p, cap, _ := iosFixture(t, true)
	p.routes = &ringRoutes{routes: map[string]map[string]string{"callee": {fieldIPhone: "", fieldIPhone2: ""}}}
	p.uas = fakeUAs{"callee": {fieldIPhone: uaRNiOS, fieldIPhone2: uaRNiOS}}
	p.WakeOffline(apicontext.New(), incomingDM("callee"), []string{"callee"})

	d := ringCancel("callee")
	d.ExcludeDeviceID = fieldIPhone
	before := cap.count()
	p.PushRingCancel(apicontext.New(), d)
	if cap.count()-before != 1 {
		t.Fatalf("want 1 cancel, got %d", cap.count()-before)
	}
	// The accepting device is passed out as is (with the connection time suffix removed), and the push service compares case-insensitively.
	if ids := operateIDs(t, cap.bodies[before]); !sameSet(ids, []string{"IPHONE-1"}) {
		t.Fatalf("the cancel excludes only the accepting iPhone, got %v", ids)
	}
}

// Switch on and no UA available: fall back to the os of /queryDevices; devices that neither side can classify stay excluded (the original behaviour).
func TestIOSAlwaysVoipFallsBackToQueryDevices(t *testing.T) {
	p, cap, rung := iosFixture(t, true)
	p.routes = &ringRoutes{routes: map[string]map[string]string{"callee": {fieldIPhone: "", fieldNoUA: ""}}}
	p.uas = fakeUAs{}
	devs := &fakeDevices{enabled: true, devs: map[string][]pushDevice{
		"callee": {{DeviceID: "IPHONE-1", OS: "ios", TokenTypes: []string{"apns", "voip"}}},
	}}
	p.devices = devs
	p.WakeOffline(apicontext.New(), incomingDM("callee"), []string{"callee"})

	if devs.calls != 1 {
		t.Fatalf("when the UA is unavailable /queryDevices is queried once, got %d", devs.calls)
	}
	if ids := operateIDs(t, bodyFor(t, cap, "callee")); !sameSet(ids, []string{"noua-1"}) {
		t.Fatalf("the iPhone is not excluded, devices whose platform cannot be determined are still excluded, got %v", ids)
	}
	if ws := rung.wsOnly["call-1"]; !sameSet(ws, []string{"noua-1"}) {
		t.Fatalf("got %v", ws)
	}
}

// Switch on and /queryDevices fails: devices whose platform cannot be determined are excluded by the original behaviour, and iOS already determined by the UA is not affected.
func TestIOSAlwaysVoipQueryDevicesFailureKeepsExclusion(t *testing.T) {
	p, cap, _ := iosFixture(t, true)
	p.routes = &ringRoutes{routes: map[string]map[string]string{"callee": {fieldIPhone: "", fieldNoUA: ""}}}
	p.uas = fakeUAs{"callee": {fieldIPhone: uaRNiOS}}
	p.devices = &fakeDevices{enabled: true, err: errors.New("503")}
	p.WakeOffline(apicontext.New(), incomingDM("callee"), []string{"callee"})

	if ids := operateIDs(t, bodyFor(t, cap, "callee")); !sameSet(ids, []string{"noua-1"}) {
		t.Fatalf("got %v", ids)
	}
}

// Switch on, group incoming call: one payload, and the exclusion list contains only the online Android.
func TestIOSAlwaysVoipOnGroupIncoming(t *testing.T) {
	p, cap, _ := iosFixture(t, true)
	p.WakeOffline(apicontext.New(), Delivery{
		Targets: []string{"callee", "callee2"},
		Event:   testEvent(CmdIncoming, "call-1", 3, map[string]any{"chatType": 2, "groupId": "g1", "inviterPubkey": "caller"}),
	}, []string{"callee", "callee2"})
	if cap.count() != 1 {
		t.Fatalf("a group incoming call is one payload, got %d", cap.count())
	}
	if ids := operateIDs(t, cap.bodies[0]); !sameSet(ids, []string{"pixel-1"}) {
		t.Fatalf("group: only the online Android is excluded, got %v", ids)
	}
}

// Skip the cancel for already-awake iOS devices (PushIOSCancelSkipAwake): an iPhone that fetched the active snapshot while ringing and is still online does not receive the cancel
// (the WS call.end already dismissed the incoming call, and pushing a cancel would make the incoming-call UI flash once more); an iPhone that never fetched the snapshot gets it as usual, and Android stays excluded as before.
func TestIOSCancelSkipAwakeExcludesAwakeOnlineIOS(t *testing.T) {
	p, cap, rung := iosFixture(t, true)
	p.config.Moss.PushIOSCancelSkipAwake = true
	p.WakeOffline(apicontext.New(), incomingDM("callee", "callee2"), []string{"callee", "callee2"})
	_ = rung.MarkAwake("call-1", []string{voipAwakeMember("callee", "iphone-1")})

	before := cap.count()
	p.PushRingCancel(apicontext.New(), ringCancel("callee", "callee2"))
	if cap.count()-before != 2 {
		t.Fatalf("callee still has an offline device and the iPhone of callee2 is not awake, so both should be sent, got %d", cap.count()-before)
	}
	for _, b := range cap.bodies[before:] {
		// Both group and DM go by the recipient list; ws-only (pixel-1) is recorded per call, and the exclusion lists of both people contain it.
		if b["chatId"] == "callee" && !sameSet(operateIDs(t, b), []string{"pixel-1", "iphone-1"}) {
			t.Fatalf("an awake online iPhone should be excluded, got %v", b["operateDeviceIDS"])
		}
		if b["chatId"] == "callee2" && !sameSet(operateIDs(t, b), []string{"pixel-1"}) {
			t.Fatalf("an online iPhone that is not awake still gets the cancel, got %v", b["operateDeviceIDS"])
		}
	}
}

// A device that is awake but offline now (WS disconnected, not in the Switchboard connections) still gets the cancel: then the cancel VoIP is the only way to end it.
func TestIOSCancelSkipAwakeStillPushesOfflineAwakeDevice(t *testing.T) {
	p, cap, rung := iosFixture(t, true)
	p.config.Moss.PushIOSCancelSkipAwake = true
	p.WakeOffline(apicontext.New(), incomingDM("callee2"), []string{"callee2"})
	_ = rung.MarkAwake("call-1", []string{voipAwakeMember("callee2", "iphone-2")})
	p.routes = &ringRoutes{routes: map[string]map[string]string{"callee2": {}}}

	before := cap.count()
	p.PushRingCancel(apicontext.New(), ringCancel("callee2"))
	if cap.count()-before != 1 {
		t.Fatalf("an offline awake device should still get the cancel, got %d", cap.count()-before)
	}
	if b := cap.bodies[before]; b["pushVoipTarget"] != pushTargetAllDevice {
		t.Fatalf("no device should be excluded, got %v %v", b["pushVoipTarget"], b["operateDeviceIDS"])
	}
}

// The awake record query fails: send as usual (the existing behaviour), and the cancel is not missed because the lookup failed.
func TestIOSCancelSkipAwakeLookupFailurePushesAsBefore(t *testing.T) {
	p, cap, rung := iosFixture(t, true)
	p.config.Moss.PushIOSCancelSkipAwake = true
	p.WakeOffline(apicontext.New(), incomingDM("callee2"), []string{"callee2"})
	rung.failAwake = true

	before := cap.count()
	p.PushRingCancel(apicontext.New(), ringCancel("callee2"))
	if cap.count()-before != 1 || cap.bodies[before]["pushVoipTarget"] != pushTargetAllDevice {
		t.Fatalf("a query failure should send to all devices, got %d", cap.count()-before)
	}
}

// Switch off (or PushIOSAlwaysVoip off): the awake record has no effect, the same as the existing behaviour.
func TestIOSCancelSkipAwakeOffIgnoresAwakeMarks(t *testing.T) {
	for _, tc := range []struct {
		name             string
		alwaysVoip, skip bool
		wantOperate      []string
	}{
		{"skip off", true, false, []string{"pixel-1"}},
		{"always voip off", false, true, []string{"iphone-1", "pixel-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, cap, rung := iosFixture(t, tc.alwaysVoip)
			p.config.Moss.PushIOSCancelSkipAwake = tc.skip
			p.WakeOffline(apicontext.New(), incomingDM("callee"), []string{"callee"})
			_ = rung.MarkAwake("call-1", []string{voipAwakeMember("callee", "iphone-1")})

			before := cap.count()
			p.PushRingCancel(apicontext.New(), ringCancel("callee"))
			if cap.count()-before != 1 || !sameSet(operateIDs(t, cap.bodies[before]), tc.wantOperate) {
				t.Fatalf("want operate %v, got %v", tc.wantOperate, cap.bodies[before:])
			}
		})
	}
}

// The mark is bound to the pubkey: someone else (callee2 or any third party) reporting callee's device ID, or a mark with only a bare device ID,
// must not make the iPhone of callee skipped; the same device ID under different pubkeys does not affect each other.
func TestIOSCancelSkipAwakeBoundToPubkey(t *testing.T) {
	p, cap, rung := iosFixture(t, true)
	p.config.Moss.PushIOSCancelSkipAwake = true
	// callee and callee2 each have an online iPhone whose device ID is "shared-1" (device IDs are self-reported by the client and not guaranteed to be globally unique).
	const fieldShared = "shared-1_2026-11-16T10:00:00.5+00:00"
	p.routes = &ringRoutes{routes: map[string]map[string]string{
		"callee":  {fieldIPhone: "", fieldShared: ""},
		"callee2": {fieldIPhone2: "", fieldShared: ""},
	}}
	p.uas = fakeUAs{
		"callee":  {fieldIPhone: uaRNiOS, fieldShared: uaRNiOS},
		"callee2": {fieldIPhone2: uaRNiOS, fieldShared: uaRNiOS},
	}
	p.WakeOffline(apicontext.New(), incomingDM("callee", "callee2"), []string{"callee", "callee2"})
	_ = rung.MarkAwake("call-1", []string{
		voipAwakeMember("callee2", "iphone-1"), // callee2 reports a device of callee
		voipAwakeMember("mallory", "iphone-2"), // a third party reports a device of callee2
		"iphone-1",                             // old format / no pubkey: ignored
		voipAwakeMember("callee2", "shared-1"), // the one that belongs to callee2 only
	})

	before := cap.count()
	p.PushRingCancel(apicontext.New(), ringCancel("callee", "callee2"))
	if cap.count()-before != 2 {
		t.Fatalf("both should receive the cancel, got %d", cap.count()-before)
	}
	for _, b := range cap.bodies[before:] {
		if b["chatId"] == "callee" && b["pushVoipTarget"] != pushTargetAllDevice {
			t.Fatalf("not a single device of callee should be skipped, got %v %v", b["pushVoipTarget"], b["operateDeviceIDS"])
		}
		if b["chatId"] == "callee2" && !sameSet(operateIDs(t, b), []string{"shared-1"}) {
			t.Fatalf("callee2 skips only the shared-1 it marked itself, got %v", b["operateDeviceIDS"])
		}
	}
}
