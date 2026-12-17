package service

import (
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// hintSettled waits for the callback of the delayed verification to finish (the single-flight marker is cleared).
func hintSettled(t *testing.T, f *fixture, callID string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		f.svc.hintMu.Lock()
		inFlight := f.svc.hintFlight[callID]
		f.svc.hintMu.Unlock()
		if !inFlight {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("deferred hint verification did not finish in time")
}

// Stream deployment (delayed verification): the webhook arrives within the delay window -> the expiry callback reads the database, finds the call advanced, and makes no snapshot query;
// the hint response itself does not query the snapshot synchronously either and returns the current state.
func TestDeferredHintSkipsSnapshotWhenWebhookArrives(t *testing.T) {
	f := newFixture(t, nil)
	f.svc.hintVerifyDelay = 100 * time.Millisecond
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	before := f.prov.snapshotCalls()

	r, bizErr := f.svc.JoinedHint(ctx, Actor{caller, "dc"}, callID)
	if bizErr != nil {
		t.Fatalf("hint: %+v", bizErr)
	}
	if r.Data["state"] != call.StateCallerJoining {
		t.Fatalf("delayed verification: the response returns the current state, got %v", r.Data["state"])
	}
	if n := f.prov.snapshotCalls() - before; n != 0 {
		t.Fatalf("the hint request must not query the snapshot synchronously, got %d", n)
	}
	f.joinedFact(t, callID, caller, "s1") // the webhook arrives after about 0.3s
	hintSettled(t, f, callID, time.Second)
	if n := f.prov.snapshotCalls() - before; n != 0 {
		t.Fatalf("the webhook has advanced the call, so the expiry callback must make no outbound call, got %d snapshot", n)
	}
	if n := len(eventsFor(f, CmdIncoming, callID)); n != 1 {
		t.Fatalf("an incoming call is sent only once, got %d", n)
	}
}

// Stream deployment: the webhook did not arrive within the delay window (lost / slow) -> on expiry the snapshot is queried and RINGING is made up.
func TestDeferredHintVerifiesWhenNoWebhook(t *testing.T) {
	f := newFixture(t, nil)
	f.svc.hintVerifyDelay = 50 * time.Millisecond
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{RoomExists: true, Participants: []mediaprovider.Participant{
		{UserID: caller, Session: "s1", JoinedAt: f.clock.Now()},
	}}
	f.prov.mu.Unlock()

	if _, bizErr := f.svc.JoinedHint(ctx, Actor{caller, "dc"}, callID); bizErr != nil {
		t.Fatalf("hint: %+v", bizErr)
	}
	hintSettled(t, f, callID, time.Second)
	if c := f.call(t, callID); c.State != call.StateRinging {
		t.Fatalf("delayed verification should make up RINGING, got %s", c.State)
	}
	if n := len(eventsFor(f, CmdIncoming, callID)); n != 1 {
		t.Fatalf("want 1 incoming, got %d", n)
	}
}

// The hint rate-limit records do not grow monotonically over time: this instance deletes them on terminal state; when the terminal state happens on another instance a TTL sweep removes them.
func TestHintQuotaIsReleased(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)
	res, _ := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	callID := res.Data["callId"].(string)
	if _, bizErr := f.svc.JoinedHint(ctx, Actor{caller, "dc"}, callID); bizErr != nil {
		t.Fatalf("hint: %+v", bizErr)
	}
	quota := func(id string) (hintQuota, bool) {
		f.svc.hintMu.Lock()
		defer f.svc.hintMu.Unlock()
		q, ok := f.svc.hintCount[id]
		return q, ok
	}
	if q, ok := quota(callID); !ok || q.n != 1 {
		t.Fatalf("precondition: the hint should count once, got %+v %v", q, ok)
	}
	if _, bizErr := f.svc.EndCall(ctx, Actor{caller, "dc"}, callID); bizErr != nil {
		t.Fatalf("end: %+v", bizErr)
	}
	if _, ok := quota(callID); ok {
		t.Fatal("after the terminal state the hint rate-limit record of this call should be deleted")
	}

	// A call that reached its terminal state on another instance: this instance can only rely on the TTL.
	stale := "stale-" + randHex(t)[:8]
	f.svc.hintMu.Lock()
	f.svc.hintCount[stale] = hintQuota{n: 3, first: time.Now().Add(-hintQuotaTTL - time.Minute)}
	f.svc.hintMu.Unlock()
	f.svc.hintAllowed("other-" + randHex(t)[:8])
	if _, ok := quota(stale); ok {
		t.Fatal("rate-limit records beyond the TTL should be swept")
	}
}
