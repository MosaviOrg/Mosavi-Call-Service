package service

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// ---------- pure decisions ----------

func TestSwitchboardDeviceBase(t *testing.T) {
	cases := map[string]string{
		"01a0e7cb-49f9-775d-bd7f-521d5169ad90_2026-10-03T04:33:04.121502252Z": "01a0e7cb-49f9-775d-bd7f-521d5169ad90",
		"01a0e7cb-49f9-775d-bd7f-521d5169ad90":                                "01a0e7cb-49f9-775d-bd7f-521d5169ad90",
		"  d1_2026-10-06T00:00:00Z ":                                          "d1",
		"":                                                                    "",
	}
	for in, want := range cases {
		if got := switchboardDeviceBase(in); got != want {
			t.Errorf("base(%q)=%q want %q", in, got, want)
		}
	}
}

func TestDeviceMatches(t *testing.T) {
	const uuid = "01a0e7cb-49f9-775d-bd7f-521d5169ad90"
	field := uuid + "_2026-10-03T04:33:04.121502252Z"
	if !deviceMatches(uuid, field) {
		t.Fatal("stored uuid must match switchboard field of the same device")
	}
	if !deviceMatches("01A0E7CB-49F9-775D-BD7F-521D5169AD90", field) {
		t.Fatal("match must be case-insensitive (iOS native UUID strings are upper-case)")
	}
	if deviceMatches(uuid, "01a0e7cb-49f9-775d-bd7f-521d5169ad91_2026-10-03T04:33:04Z") {
		t.Fatal("different device must not match")
	}
	if deviceMatches("", field) {
		t.Fatal("empty stored device id must never match")
	}
	// Same prefix but not the same UUID (prevents a HasPrefix-style mismatch).
	if deviceMatches("01a0e7cb", field) {
		t.Fatal("prefix of a uuid must not match")
	}
}

func TestOfflineEndsCall(t *testing.T) {
	base := call.Call{CallType: call.CallTypeOneToOne, State: call.StateConnected,
		CallerPubkey: "ca", CalleePubkey: "ce", CallerDeviceID: "dc", AcceptedDeviceID: "d1"}
	f := func(dev string) string { return dev + "_2026-10-06T00:00:00Z" }
	cases := []struct {
		name   string
		mut    func(c *call.Call)
		pubkey string
		dev    string
		want   bool
	}{
		{"caller device", nil, "ca", f("dc"), true},
		{"callee accepted device", nil, "ce", f("d1"), true},
		{"callee other device", nil, "ce", f("d2"), false},
		{"caller other device", nil, "ca", f("d9"), false},
		{"third party", nil, "xx", f("dc"), false},
		{"answered", func(c *call.Call) { c.State = call.StateAnswered }, "ce", f("d1"), true},
		{"ringing out of scope", func(c *call.Call) { c.State = call.StateRinging }, "ca", f("dc"), false},
		{"caller joining out of scope", func(c *call.Call) { c.State = call.StateCallerJoining }, "ca", f("dc"), false},
		{"terminal", func(c *call.Call) { c.State = call.StateEnded }, "ca", f("dc"), false},
		{"group", func(c *call.Call) { c.CallType = call.CallTypeGroup }, "ca", f("dc"), false},
	}
	for _, tc := range cases {
		c := base
		if tc.mut != nil {
			tc.mut(&c)
		}
		if got := offlineEndsCall(&c, tc.pubkey, tc.dev); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}

func TestReconnectedIn(t *testing.T) {
	off := "d1_2026-10-06T00:00:00.1Z"
	cases := []struct {
		name   string
		routes map[string]string
		want   bool
	}{
		{"no routes", nil, false},
		{"only the dead connection (HDEL not yet applied)", map[string]string{off: "q"}, false},
		{"other device of same user", map[string]string{"d2_2026-10-06T00:00:01Z": "q"}, false},
		{"same device reconnected", map[string]string{"d1_2026-10-06T00:00:01.5Z": "q"}, true},
		{"same device reconnected, case differs", map[string]string{"D1_2026-10-06T00:00:01.5Z": "q"}, true},
		{"stale + reconnect", map[string]string{off: "q", "d1_2026-10-06T00:00:02Z": "q2"}, true},
	}
	for _, tc := range cases {
		if got := reconnectedIn(tc.routes, off); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}

// ---------- with database: confirmation window / reconnect / idempotency ----------

type fakeRoutes struct {
	mu     sync.Mutex
	routes map[string]map[string]string
	err    error
}

func (f *fakeRoutes) DeviceRoutes(pubkey string) (map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	out := map[string]string{}
	for k, v := range f.routes[pubkey] {
		out[k] = v
	}
	return out, nil
}

func (f *fakeRoutes) set(pubkey string, fields ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.routes == nil {
		f.routes = map[string]map[string]string{}
	}
	m := map[string]string{}
	for _, x := range fields {
		m[x] = ""
	}
	f.routes[pubkey] = m
}

const testConfirm = 80 * time.Millisecond

// terminalEnds takes only the call.end of the terminal state (the stop-ringing call.end sent to the callee's other devices on accepting does not count).
func terminalEnds(f *fixture, callID string) []Delivery {
	var out []Delivery
	for _, d := range f.sink.byCmd(CmdEnd) {
		st, _ := d.Event.Data["state"].(call.State)
		if d.Event.CallID == callID && st.Terminal() {
			out = append(out, d)
		}
	}
	return out
}

func sbField(dev string) string { return dev + "_" + time.Now().UTC().Format(time.RFC3339Nano) }

func presenceMsg(pubkey, field string) []byte {
	return []byte(`{"type":"presence","event":"offline","pubkey":"` + pubkey + `","device_id":"` + field + `","timestamp":1}`)
}

// The process of the callee's accepting device is killed: offline arrives -> no reconnect within the window -> ENDED (network), going through the unified terminal path (room deletion + record + call.end).
func TestPresenceOfflineEndsConnectedCall(t *testing.T) {
	f := newFixture(t, nil)
	callID, caller, callee := connectedDM(t, f)
	routes := &fakeRoutes{}
	w := newPresenceWatcher(f.svc, routes, testConfirm)
	defer w.Stop()

	w.HandleMessage(presenceMsg(callee, sbField("d1")))
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("must not end before the confirm window, got %s", c.State)
	}
	c := waitState(t, f, callID, call.StateEnded, 2*time.Second)
	if c.State != call.StateEnded || c.EndReason != call.ReasonNetwork {
		t.Fatalf("want ENDED(network), got %s(%s)", c.State, c.EndReason)
	}
	if !hasTask(t, f, "room", callID) || !hasTask(t, f, "nostr", callID) {
		t.Fatal("presence end must enqueue room delete + nostr record like every other end")
	}
	ends := terminalEnds(f, callID)
	if len(ends) != 1 || len(ends[0].Targets) != 2 {
		t.Fatalf("want one terminal call.end to both parties, got %+v", ends)
	}
	_ = caller
	var src, reason string
	rows, err := f.db.QueryContext(apicontext.New(),
		"SELECT transition_source, reason FROM call_state_transitions WHERE call_id=$1 AND to_state='ENDED'", callID)
	if err != nil {
		t.Fatalf("transition query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing ENDED transition row")
	}
	if err := rows.Scan(&src, &reason); err != nil {
		t.Fatalf("transition row: %v", err)
	}
	if src != string(call.SourcePresence) || reason != offlineNote {
		t.Fatalf("audit must record presence/device_offline, got %s/%s", src, reason)
	}
}

// The caller goes offline during ANSWERED (the callee accepted but has not joined the room) -> FAILED (network), and the record is by "never connected" (cancelled).
func TestPresenceOfflineAnsweredFails(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, be := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if be != nil {
		t.Fatalf("create: %+v", be)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, caller, "s1")
	if _, be := f.svc.AcceptCall(ctx, Actor{callee, "d1"}, callID); be != nil {
		t.Fatalf("accept: %+v", be)
	}
	w := newPresenceWatcher(f.svc, &fakeRoutes{}, testConfirm)
	defer w.Stop()
	w.HandleMessage(presenceMsg(caller, sbField("dc")))
	c := waitState(t, f, callID, call.StateFailed, 2*time.Second)
	if c.State != call.StateFailed || c.EndReason != call.ReasonNetwork {
		t.Fatalf("want FAILED(network), got %s(%s)", c.State, c.EndReason)
	}
	if got := nostrCallState(c); got != nostrStateCanceled {
		t.Fatalf("never-connected end must be recorded canceled, got %q", got)
	}
}

// The same device reconnects within the window (a new connection appears in the Switchboard connections) -> not ended; only the leftover entry of the dead connection remains -> ended as usual.
func TestPresenceOfflineSparesReconnect(t *testing.T) {
	f := newFixture(t, nil)
	callID, _, callee := connectedDM(t, f)
	routes := &fakeRoutes{}
	w := newPresenceWatcher(f.svc, routes, testConfirm)
	defer w.Stop()

	dead := sbField("d1")
	routes.set(callee, dead, "d1_2099-01-01T00:00:00Z") // the new connection has been written
	w.HandleMessage(presenceMsg(callee, dead))
	time.Sleep(testConfirm + 300*time.Millisecond)
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("reconnected device must keep the call, got %s(%s)", c.State, c.EndReason)
	}

	routes.set(callee, dead) // only the leftover field of the dead connection itself remains
	w.HandleMessage(presenceMsg(callee, dead))
	if c := waitState(t, f, callID, call.StateEnded, 2*time.Second); c.State != call.StateEnded {
		t.Fatalf("a stale entry of the dead connection is not a reconnect, got %s", c.State)
	}
}

// The Switchboard connections cannot be queried (Redis failure) -> not ended (handed back to the media-side fallback), no hang-up when unsure.
func TestPresenceOfflineRouteErrorKeepsCall(t *testing.T) {
	f := newFixture(t, nil)
	callID, _, callee := connectedDM(t, f)
	w := newPresenceWatcher(f.svc, &fakeRoutes{err: errors.New("redis down")}, testConfirm)
	defer w.Stop()
	w.HandleMessage(presenceMsg(callee, sbField("d1")))
	time.Sleep(testConfirm + 300*time.Millisecond)
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("route lookup failure must not end the call, got %s", c.State)
	}
}

// A device that is not the in-call device (another device of the callee), an online event, the ringing phase: never ended.
func TestPresenceOfflineIgnoresUnrelated(t *testing.T) {
	f := newFixture(t, nil)
	callID, caller, callee := connectedDM(t, f)
	w := newPresenceWatcher(f.svc, &fakeRoutes{}, testConfirm)
	defer w.Stop()
	w.HandleMessage(presenceMsg(callee, sbField("d2")))
	w.HandleMessage([]byte(`{"type":"presence","event":"online","pubkey":"` + caller + `","device_id":"` + sbField("dc") + `"}`))
	w.HandleMessage([]byte(`{"type":"client_message","pubkey":"` + caller + `"}`))
	w.HandleMessage([]byte(`not json`))
	time.Sleep(testConfirm + 300*time.Millisecond)
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("unrelated presence must not end the call, got %s(%s)", c.State, c.EndReason)
	}

	// The caller goes offline during ringing: out of scope for this feature and the behaviour is unchanged (still wrapped up by LeaveConfirm / ring timeout).
	ctx := apicontext.New()
	c2, ce2 := randHex(t), randHex(t)
	res, be := f.svc.CreateCall(ctx, Actor{c2, "dc"}, ChatTypeDM, ce2, false, nil)
	if be != nil {
		t.Fatalf("create: %+v", be)
	}
	ringID := res.Data["callId"].(string)
	f.joinedFact(t, ringID, c2, "s1")
	w.HandleMessage(presenceMsg(c2, sbField("dc")))
	time.Sleep(testConfirm + 300*time.Millisecond)
	if c := f.call(t, ringID); c.State != call.StateRinging {
		t.Fatalf("ringing phase is out of scope, got %s", c.State)
	}
}

// Idempotency: independent of the order relative to the LeaveConfirm / webhook ending, and with concurrent repeats only one takes effect.
func TestEndOnDeviceOfflineIdempotent(t *testing.T) {
	f := newFixture(t, nil)
	callID, _, callee := connectedDM(t, f)
	field := sbField("d1")

	var wg sync.WaitGroup
	var mu sync.Mutex
	endedN := 0
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ended, err := f.svc.EndOnDeviceOffline(apicontext.New(), callee, field)
			if err != nil {
				t.Errorf("end: %v", err)
			}
			if ended {
				mu.Lock()
				endedN++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if endedN != 1 {
		t.Fatalf("exactly one concurrent end must win, got %d", endedN)
	}
	if n := len(terminalEnds(f, callID)); n != 1 {
		t.Fatalf("exactly one terminal call.end, got %d", n)
	}
	if c := f.call(t, callID); c.State != call.StateEnded {
		t.Fatalf("want ENDED, got %s", c.State)
	}
	// Arriving after another path has already ended it: no transition and no event again (the slot is already released and the call cannot be found).
	if _, ended, err := f.svc.EndOnDeviceOffline(apicontext.New(), callee, field); ended || err != nil {
		t.Fatalf("late presence must be a no-op, ended=%v err=%v", ended, err)
	}
}

// A call already ended by LeaveConfirm and a late presence -> no side effect.
func TestPresenceAfterLeaveConfirmEndIsNoop(t *testing.T) {
	f := newFixture(t, nil)
	f.svc.timers.LeaveConfirm = 50 * time.Millisecond
	callID, _, callee := connectedDM(t, f)
	f.leftFact(t, callID, callee, "s2")
	f.clock.Advance(time.Second)
	f.svc.expireLeaveConfirm(apicontext.New(), callID)
	if c := f.call(t, callID); c.State != call.StateEnded {
		t.Fatalf("leave confirm must end first, got %s", c.State)
	}
	before := len(terminalEnds(f, callID))
	if _, ended, err := f.svc.EndOnDeviceOffline(apicontext.New(), callee, sbField("d1")); ended || err != nil {
		t.Fatalf("presence after end must be a no-op, ended=%v err=%v", ended, err)
	}
	if len(terminalEnds(f, callID)) != before {
		t.Fatal("no extra call.end after the call already ended")
	}
}

// Two consecutive offlines of the same device set only one confirmation timer; after Stop nothing ends any more.
func TestPresenceWatcherDedupAndStop(t *testing.T) {
	f := newFixture(t, nil)
	callID, _, callee := connectedDM(t, f)
	w := newPresenceWatcher(f.svc, &fakeRoutes{}, 200*time.Millisecond)
	w.HandleMessage(presenceMsg(callee, sbField("d1")))
	w.HandleMessage(presenceMsg(callee, sbField("d1")))
	w.mu.Lock()
	n := len(w.pending)
	w.mu.Unlock()
	if n != 1 {
		t.Fatalf("one pending confirm per device, got %d", n)
	}
	w.Stop()
	time.Sleep(400 * time.Millisecond)
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("stopped watcher must not end calls, got %s", c.State)
	}
}

// ---------- LeaveConfirmTrustDB: the database has confirmed someone left and did not return -> no snapshot is queried ----------

func TestLeaveConfirmTrustDBSkipsSnapshot(t *testing.T) {
	f := newFixture(t, nil)
	f.svc.leaveConfirmTrustDB = true
	f.svc.timers.LeaveConfirm = 50 * time.Millisecond
	callID, _, callee := connectedDM(t, f)
	f.leftFact(t, callID, callee, "s2")
	f.clock.Advance(time.Second)
	snaps := f.prov.snapshotCalls()
	f.svc.expireLeaveConfirm(apicontext.New(), callID)
	c := f.call(t, callID)
	if c.State != call.StateEnded || c.EndReason != call.ReasonNetwork {
		t.Fatalf("want ENDED(network), got %s(%s)", c.State, c.EndReason)
	}
	if f.prov.snapshotCalls() != snaps {
		t.Fatal("trustDB must not query the provider snapshot when the DB already shows the leave")
	}
}

// When off (the default) the snapshot is queried as usual, and people in the room in the snapshot can save the call.
func TestLeaveConfirmDefaultStillUsesSnapshot(t *testing.T) {
	f := newFixture(t, nil)
	f.svc.timers.LeaveConfirm = 50 * time.Millisecond
	callID, caller, callee := connectedDM(t, f)
	f.leftFact(t, callID, callee, "s2")
	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{RoomExists: true, Participants: []mediaprovider.Participant{
		{UserID: caller, Session: "s1", JoinedAt: f.clock.Now()},
		{UserID: callee, Session: "s3", JoinedAt: f.clock.Now()},
	}}
	f.prov.mu.Unlock()
	f.clock.Advance(time.Second)
	snaps := f.prov.snapshotCalls()
	f.svc.expireLeaveConfirm(apicontext.New(), callID)
	if f.prov.snapshotCalls() == snaps {
		t.Fatal("default path must query the snapshot")
	}
	if c := f.call(t, callID); c.State != call.StateConnected {
		t.Fatalf("snapshot presence must spare the call, got %s(%s)", c.State, c.EndReason)
	}
}
