package service

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// fakeRingAlerts: callId -> devices that reported not being alerted; hints are the hint quotas already taken ("<caller>|<callee>", all treated as inside the window).
type fakeRingAlerts struct {
	marked  map[string][]string
	failGet bool
	gets    int

	hints   map[string]bool
	takeErr error
	takes   int           // number of TakeHint calls (= attempts to take the quota)
	window  time.Duration // window passed to the latest TakeHint
}

func (f *fakeRingAlerts) TakeHint(caller, callee string, window time.Duration) (bool, error) {
	f.takes++
	f.window = window
	if f.takeErr != nil {
		return false, f.takeErr
	}
	if f.hints == nil {
		f.hints = map[string]bool{}
	}
	k := caller + "|" + callee
	if f.hints[k] {
		return false, nil
	}
	f.hints[k] = true
	return true, nil
}

func (f *fakeRingAlerts) MarkNotAlerted(callID string, ids []string) error {
	if f.marked == nil {
		f.marked = map[string][]string{}
	}
	f.marked[callID] = mergeDeviceIDs(f.marked[callID], ids)
	return nil
}

func (f *fakeRingAlerts) ClearNotAlerted(callID string, ids []string) error {
	drop := map[string]bool{}
	for _, id := range ids {
		drop[id] = true
	}
	var kept []string
	for _, id := range f.marked[callID] {
		if !drop[id] {
			kept = append(kept, id)
		}
	}
	f.marked[callID] = kept
	return nil
}

func (f *fakeRingAlerts) NotAlerted(callID string) ([]string, error) {
	f.gets++
	if f.failGet {
		return nil, errors.New("store unavailable")
	}
	return f.marked[callID], nil
}

// deviceListDirectory: pubkey -> device IDs. queried counts the lookups.
type deviceListDirectory struct {
	devices map[string][]string
	err     error
	queried *int
}

func (d deviceListDirectory) Devices(_ *apicontext.ApiContext, pubkeys []string) (map[string][]Device, error) {
	if d.queried != nil {
		*d.queried++
	}
	if d.err != nil {
		return nil, d.err
	}
	out := map[string][]Device{}
	for _, pk := range pubkeys {
		for _, id := range d.devices[pk] {
			out[pk] = append(out[pk], Device{DeviceID: id})
		}
	}
	return out, nil
}

func boolRef(b bool) *bool { return &b }

// [API-008]: only reports from the callee of a ringing 1v1 call are accepted; the device comes from the authentication context (bare ID, lower case);
// alerted=true retracts. Recorded only, no state change.
func TestReportRingStatus(t *testing.T) {
	f := newFixture(t, nil)
	alerts := &fakeRingAlerts{}
	f.svc.ringAlerts = alerts
	ctx := apicontext.New()
	caller, callee, stranger := randHex(t), randHex(t), randHex(t)
	callID := ringingDM(t, f, caller, callee)
	before := f.call(t, callID)
	friend := boolRef(true)

	if _, be := f.svc.ReportRingStatus(ctx, Actor{callee, "PHONE-7F_2025-05-05T08:00:00Z"}, callID, false, friend, "filtered"); be != nil {
		t.Fatalf("callee report: %+v", be)
	}
	if got := alerts.marked[callID]; !sameSet(got, []string{"phone-7f"}) {
		t.Fatalf("should record the bare device ID (lower case), got %v", got)
	}
	if after := f.call(t, callID); after.State != call.StateRinging || after.StateVersion != before.StateVersion {
		t.Fatalf("a report must not change the call state, got %s v%d", after.State, after.StateVersion)
	}
	if n := len(f.sink.items); n == 0 {
		t.Fatal("precondition: the incoming-call events should already exist")
	}
	sent := len(f.sink.items)
	if _, be := f.svc.ReportRingStatus(ctx, Actor{callee, "tablet-3c"}, callID, false, friend, ""); be != nil {
		t.Fatalf("second device report: %+v", be)
	}
	if len(f.sink.items) != sent {
		t.Fatal("a report must not send any event")
	}

	for name, a := range map[string]Actor{"caller": {caller, "dev-c"}, "unrelated user": {stranger, "dev-x"}} {
		if _, be := f.svc.ReportRingStatus(ctx, a, callID, false, friend, "filtered"); be == nil || be.Code != xerror.CodeCallStateInvalid {
			t.Fatalf("a report from the %s should be 8610, got %+v", name, be)
		}
	}
	if _, be := f.svc.ReportRingStatus(ctx, Actor{callee, "dev-d"}, uuid.NewString(), false, friend, "filtered"); be == nil || be.Code != xerror.CodeCallStateInvalid {
		t.Fatalf("an unknown call should be 8610, got %+v", be)
	}

	// The same device rang later: retract (callerFriend not required).
	if _, be := f.svc.ReportRingStatus(ctx, Actor{callee, "phone-7f"}, callID, true, nil, ""); be != nil {
		t.Fatalf("alerted=true: %+v", be)
	}
	if got := alerts.marked[callID]; !sameSet(got, []string{"tablet-3c"}) {
		t.Fatalf("alerted=true should remove that device, got %v", got)
	}

	// No longer ringing (after the callee declined): 8610, not recorded.
	if _, be := f.svc.EndCall(ctx, Actor{callee, "tablet-3c"}, callID); be != nil {
		t.Fatalf("reject: %+v", be)
	}
	if _, be := f.svc.ReportRingStatus(ctx, Actor{callee, "phone-9d"}, callID, false, friend, "filtered"); be == nil || be.Code != xerror.CodeCallStateInvalid {
		t.Fatalf("not ringing should be 8610, got %+v", be)
	}

	// Store not configured: succeeds as usual (logged only).
	f.svc.ringAlerts = nil
	other := ringingDM(t, f, randHex(t), callee)
	if _, be := f.svc.ReportRingStatus(ctx, Actor{callee, "phone-7f"}, other, false, friend, "filtered"); be != nil {
		t.Fatalf("a nil store should succeed, got %+v", be)
	}
}

// The hint is given only between friends. alerted=false without callerFriend / with false -> not recorded, the response is the same success,
// the caller's call.end on ring timeout carries no calleeNotAlerted and no quota is taken; a non-callee still gets 8610 (identity and state are checked before friendship).
func TestReportRingStatusRequiresCallerFriend(t *testing.T) {
	for name, friend := range map[string]*bool{"callerFriend absent": nil, "callerFriend=false": boolRef(false)} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, nil)
			alerts := &fakeRingAlerts{}
			f.svc.ringAlerts = alerts
			ctx := apicontext.New()
			caller, callee := randHex(t), randHex(t)
			f.svc.devices = deviceListDirectory{devices: map[string][]string{callee: {"phone-7f"}}}
			callID := ringingDM(t, f, caller, callee)

			res, be := f.svc.ReportRingStatus(ctx, Actor{callee, "phone-7f"}, callID, false, friend, "filtered")
			if be != nil || res == nil || string(res.Raw) != "{}" {
				t.Fatalf("the response should be the same as a recorded one ({}), got %+v %+v", res, be)
			}
			if got := alerts.marked[callID]; len(got) != 0 {
				t.Fatalf("a report about a non-friend must not be recorded, got %v", got)
			}
			if _, be := f.svc.ReportRingStatus(ctx, Actor{caller, "dev-c"}, callID, false, friend, ""); be == nil || be.Code != xerror.CodeCallStateInvalid {
				t.Fatalf("a caller report should still be 8610, got %+v", be)
			}

			f.clock.Advance(46 * time.Second)
			f.svc.scanOnce(ctx)
			if got := notAlertedMarksFor(t, f, callID); len(got) != 2 || got[caller] || got[callee] {
				t.Fatalf("the caller must not get calleeNotAlerted, got %v", got)
			}
			if alerts.takes != 0 {
				t.Fatalf("no quota should be taken without a record, takes=%d", alerts.takes)
			}
		})
	}
}

// notAlertedMarksFor: whether the call.end each recipient of this call received carries data.calleeNotAlerted (each one should receive exactly one).
// When present it must be true (false is never written); a 1v1 call.end never carries endReason.
func notAlertedMarksFor(t *testing.T, f *fixture, callID string) map[string]bool {
	t.Helper()
	got := map[string]bool{}
	for _, d := range f.sink.byCmd(CmdEnd) {
		if d.Event.CallID != callID {
			continue
		}
		v, present := d.Event.Data[dataCalleeNotAlerted]
		if present && v != true {
			t.Fatalf("calleeNotAlerted must be true or absent, got %#v", v)
		}
		if d.Event.EndReasonKey != "" {
			t.Fatalf("a 1v1 call.end must not carry EndReasonKey, got %q", d.Event.EndReasonKey)
		}
		for _, target := range d.Targets {
			if _, dup := got[target]; dup {
				t.Fatalf("each recipient should receive exactly one call.end: %s", target)
			}
			got[target] = present
		}
	}
	return got
}

// Ring timeout: **every** device of the callee reported not being alerted and the quota of this pair is still available -> only the caller's call.end carries
// data.calleeNotAlerted; one device did not report / the device directory failed / no device directory / quota used / taking the quota failed -> unchanged (field absent).
// The call record is still MISSED (timeout), and the callee still gets the missed-call notice and the cancel push. The quota is attempted only when "every device was not alerted";
// a plain timeout or no report takes none. The active snapshot is not an outlet of this mark: 1v1 terminal states are not in the snapshot, so the caller gets an empty list after the timeout.
func TestExpireRingCallerMarkWhenCalleeNotAlerted(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reported []string // devices the callee reported
		devices  []string // the callee's devices in the device directory
		dirErr   error
		noDir    bool
		failGet  bool
		hintUsed bool  // this pair already got the hint within the window
		takeErr  error // TakeHint fails
		want     bool
		wantTake bool // the quota should be attempted
	}{
		{name: "every device reported", reported: []string{"phone-7f", "tablet-3c"}, devices: []string{"PHONE-7F", "tablet-3c"}, want: true, wantTake: true},
		{name: "every device reported but already hinted in the window", reported: []string{"phone-7f"}, devices: []string{"phone-7f"}, hintUsed: true, wantTake: true},
		{name: "every device reported but taking the quota failed", reported: []string{"phone-7f"}, devices: []string{"phone-7f"}, takeErr: errors.New("store unavailable"), wantTake: true},
		{name: "one device did not report (may have rung)", reported: []string{"phone-7f"}, devices: []string{"phone-7f", "droid-5a"}},
		{name: "no report at all", devices: []string{"phone-7f"}},
		{name: "device directory failed", reported: []string{"phone-7f"}, dirErr: errors.New("directory unavailable")},
		{name: "no device in the directory", reported: []string{"phone-7f"}},
		{name: "no device directory", reported: []string{"phone-7f"}, noDir: true},
		{name: "reading the reports failed", reported: []string{"phone-7f"}, devices: []string{"phone-7f"}, failGet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, nil)
			ctx := apicontext.New()
			caller, callee := randHex(t), randHex(t)
			callID := ringingDM(t, f, caller, callee)
			alerts := &fakeRingAlerts{failGet: tc.failGet, takeErr: tc.takeErr}
			for _, d := range tc.reported {
				_ = alerts.MarkNotAlerted(callID, []string{d})
			}
			if tc.hintUsed {
				alerts.hints = map[string]bool{caller + "|" + callee: true}
			}
			f.svc.ringAlerts = alerts
			queried := 0
			if !tc.noDir {
				f.svc.devices = deviceListDirectory{devices: map[string][]string{callee: tc.devices}, err: tc.dirErr, queried: &queried}
			}

			f.clock.Advance(46 * time.Second) // ringing lasts 45s
			f.svc.scanOnce(ctx)
			if c := f.call(t, callID); c.State != call.StateMissed || c.EndReason != call.ReasonTimeout {
				t.Fatalf("should still be MISSED(timeout), got %s(%s)", c.State, c.EndReason)
			}
			got := notAlertedMarksFor(t, f, callID)
			if len(got) != 2 || got[caller] != tc.want || got[callee] {
				t.Fatalf("call.end calleeNotAlerted: want caller=%t callee=false, got %v", tc.want, got)
			}
			if res, be := f.svc.ActiveCalls(ctx, Actor{caller, "dev-c"}); be != nil || string(res.Raw) != `{"calls":[]}` {
				t.Fatalf("the caller's active snapshot should be empty (1v1 terminal states are not in the snapshot), got %+v %+v", res, be)
			}
			if targets, _ := missedFor(f, callID); !sameSet(targets, []string{callee}) {
				t.Fatalf("the callee should still get the missed-call notice, got %v", targets)
			}
			if len(tc.reported) == 0 && queried != 0 {
				t.Fatal("the device directory must not be queried without reports")
			}
			if wantTakes := map[bool]int{true: 1, false: 0}[tc.wantTake]; alerts.takes != wantTakes {
				t.Fatalf("quota attempts want %d, got %d", wantTakes, alerts.takes)
			}
			if tc.wantTake && alerts.window != defaultNotAlertedHintWindow {
				t.Fatalf("without configuration the window should be the default %v, got %v", defaultNotAlertedHintWindow, alerts.window)
			}
		})
	}
}

// Rate limit: the second "not alerted on every device" timeout of the same caller -> callee pair within the window no longer carries calleeNotAlerted,
// both sides still get call.end and the callee still gets the missed-call notice; the reverse direction and another caller are counted separately.
// Reports go through [API-008] (callerFriend=true), and the window comes from Options.
func TestExpireRingNotAlertedHintRateLimitedPerPair(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	alerts := &fakeRingAlerts{}
	f.svc.ringAlerts = alerts
	f.svc.notAlertedHintWindow = 2 * time.Hour
	a, b, c := randHex(t), randHex(t), randHex(t)
	f.svc.devices = deviceListDirectory{devices: map[string][]string{a: {"phone-a"}, b: {"phone-b"}, c: {"phone-c"}}}
	friend := boolRef(true)

	// ring: caller calls callee, the only device of callee reports not alerted, ringing times out; returns whether each call.end of this call carries the mark.
	ring := func(caller, callee, calleeDevice string) (string, map[string]bool) {
		t.Helper()
		callID := ringingDM(t, f, caller, callee)
		if _, be := f.svc.ReportRingStatus(ctx, Actor{callee, calleeDevice}, callID, false, friend, "filtered"); be != nil {
			t.Fatalf("report: %+v", be)
		}
		f.clock.Advance(46 * time.Second)
		f.svc.scanOnce(ctx)
		if st := f.call(t, callID); st.State != call.StateMissed || st.EndReason != call.ReasonTimeout {
			t.Fatalf("should still be MISSED(timeout), got %s(%s)", st.State, st.EndReason)
		}
		return callID, notAlertedMarksFor(t, f, callID)
	}

	if _, got := ring(a, b, "phone-b"); !got[a] || got[b] {
		t.Fatalf("A->B first time: the caller should get the mark, got %v", got)
	}
	second, got := ring(a, b, "phone-b")
	if len(got) != 2 || got[a] || got[b] {
		t.Fatalf("A->B second time within the window: no mark, both still get one call.end each, got %v", got)
	}
	if targets, _ := missedFor(f, second); !sameSet(targets, []string{b}) {
		t.Fatalf("when rate-limited the callee should still get the missed-call notice, got %v", targets)
	}
	if _, got := ring(b, a, "phone-a"); !got[b] || got[a] {
		t.Fatalf("the reverse direction B->A is not affected by A->B, got %v", got)
	}
	if _, got := ring(c, b, "phone-b"); !got[c] || got[b] {
		t.Fatalf("another caller C->B is not affected by A->B, got %v", got)
	}
	if alerts.takes != 4 || alerts.window != 2*time.Hour {
		t.Fatalf("each all-not-alerted timeout takes one quota and the window comes from the configuration: takes=%d window=%v", alerts.takes, alerts.window)
	}
}

// Redis implementation: record / retract / read, with a TTL.
func TestRedisRingAlertStore(t *testing.T) {
	var cfg config.Env
	cfg.RedisConfig.Host, cfg.RedisConfig.Port = "127.0.0.1", startRedis(t)
	sb := infra.NewSwitchboardRedis(cfg)
	t.Cleanup(func() { _ = sb.Client.Close() })
	store := NewRingAlertStore(sb)
	if store == nil {
		t.Fatal("with Redis configured an implementation should be returned")
	}
	if NewRingAlertStore(nil) != nil {
		t.Fatal("without Redis it should be nil")
	}
	if err := store.MarkNotAlerted("call-r1", []string{"phone-7f", "tablet-3c"}); err != nil {
		t.Fatal(err)
	}
	if err := store.ClearNotAlerted("call-r1", []string{"phone-7f"}); err != nil {
		t.Fatal(err)
	}
	got, err := store.NotAlerted("call-r1")
	if err != nil || !sameSet(got, []string{"tablet-3c"}) {
		t.Fatalf("got %v %v", got, err)
	}
	if ttl := sb.Client.TTL("callsvc:ring-not-alerted:call-r1").Val(); ttl <= 0 || ttl > voipRungTTL {
		t.Fatalf("should carry a TTL, got %v", ttl)
	}
	if got, err := store.NotAlerted("call-other"); err != nil || len(got) != 0 {
		t.Fatalf("another call should be empty, got %v %v", got, err)
	}
}

// Hint quota of the Redis implementation: SET NX EX, TTL about the window, per direction; with many goroutines racing for the same pair only one succeeds;
// a window <= 0 is an error and nothing is written.
func TestRedisRingAlertHintQuota(t *testing.T) {
	var cfg config.Env
	cfg.RedisConfig.Host, cfg.RedisConfig.Port = "127.0.0.1", startRedis(t)
	sb := infra.NewSwitchboardRedis(cfg)
	t.Cleanup(func() { _ = sb.Client.Close() })
	store := NewRingAlertStore(sb)

	window := 90 * time.Second
	if ok, err := store.TakeHint("from-1", "to-2", window); err != nil || !ok {
		t.Fatalf("the first attempt should succeed, got %t %v", ok, err)
	}
	if ttl := sb.Client.TTL("callsvc:ring-not-alerted-hint:from-1:to-2").Val(); ttl <= window-5*time.Second || ttl > window {
		t.Fatalf("the TTL should be about the window %v, got %v", window, ttl)
	}
	if ok, err := store.TakeHint("from-1", "to-2", window); err != nil || ok {
		t.Fatalf("the second attempt within the window should fail, got %t %v", ok, err)
	}
	if ttl := sb.Client.TTL("callsvc:ring-not-alerted-hint:from-1:to-2").Val(); ttl > window || ttl <= window-5*time.Second {
		t.Fatalf("a failed attempt must not refresh / clear the TTL, got %v", ttl)
	}
	for _, pair := range [][2]string{{"to-2", "from-1"}, {"from-3", "to-2"}} {
		if ok, err := store.TakeHint(pair[0], pair[1], window); err != nil || !ok {
			t.Fatalf("%s->%s should be counted separately, got %t %v", pair[0], pair[1], ok, err)
		}
	}
	for _, bad := range []time.Duration{0, -time.Second} {
		if ok, err := store.TakeHint("from-9", "to-9", bad); err == nil || ok {
			t.Fatalf("window %v should be an error, got %t %v", bad, ok, err)
		}
	}
	if n := sb.Client.Exists("callsvc:ring-not-alerted-hint:from-9:to-9").Val(); n != 0 {
		t.Fatal("nothing should be written for an invalid window (it would never expire)")
	}

	const n = 32
	var wg sync.WaitGroup
	var won, failed atomic.Int32
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ok, err := store.TakeHint("from-p", "to-q", time.Minute)
			if err != nil {
				failed.Add(1)
			} else if ok {
				won.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if won.Load() != 1 || failed.Load() != 0 {
		t.Fatalf("racing for the same pair should let exactly one succeed, won=%d failed=%d", won.Load(), failed.Load())
	}
}
