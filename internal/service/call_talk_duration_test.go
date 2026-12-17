package service

import (
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// The duration of a call record is **the overlap of the time both parties were really in the room together**, not EndedAt-ConnectedAt.
//
// On the fallback path for leaving the room EndedAt is about 10s later than the last person leaving (5s leave-confirm + scan interval),
// and computed as the difference of state times every call that ended through the fallback would gain these 10s out of nowhere.
// This test pins it with real session rows: if one party leaves first, the duration ends at that moment.
func TestTalkDurationIsPresenceOverlapNotEndedAt(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	caller, callee := randHex(t), randHex(t)

	res, bizErr := f.svc.CreateCall(ctx, Actor{caller, "dc"}, ChatTypeDM, callee, false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)

	f.joinedFact(t, callID, caller, "s-caller")
	if _, bizErr := f.svc.AcceptCall(ctx, Actor{callee, "de"}, callID); bizErr != nil {
		t.Fatalf("accept: %+v", bizErr)
	}
	f.joinedFact(t, callID, callee, "s-callee")

	// After 30s of call the caller leaves the room first and the callee leaves 0.3s later: the real call lasts until the caller leaves.
	f.clock.Advance(30 * time.Second)
	callerLeftAt := f.clock.Now().UnixMilli()
	f.leftFact(t, callID, caller, "s-caller")
	f.clock.Advance(300 * time.Millisecond)
	f.leftFact(t, callID, callee, "s-callee")

	c := f.call(t, callID)
	if c.ConnectedAt <= 0 {
		t.Fatal("precondition: the call should be connected")
	}
	// The server fallback converges to the terminal state only about 10s after both leave the room.
	c.EndedAt = f.clock.Now().Add(10 * time.Second).UnixMilli()

	want := callerLeftAt - c.ConnectedAt
	if got := f.svc.talkDurationMS(ctx, c); got != want {
		t.Fatalf("the duration should stop at the party who left first (%d) and exclude the convergence delay: want %d, got %d (EndedAt diff=%d)",
			callerLeftAt, want, got, c.EndedAt-c.ConnectedAt)
	}
}

// Boundaries of the interval computation: reconnect gaps are deducted, a missing leave fact is closed at EndedAt, and tombstones have no interval.
func TestPresenceOverlap(t *testing.T) {
	const ended = int64(100_000)
	spans := func(ss ...repo.SessionSpan) []repo.SessionSpan { return ss }

	for _, tc := range []struct {
		name  string
		spans []repo.SessionSpan
		want  int64
	}{
		{"both in the room until the end", spans(
			repo.SessionSpan{User: "a", JoinedAt: 1000},
			repo.SessionSpan{User: "b", JoinedAt: 2000},
		), ended - 2000},
		{"one party leaves first", spans(
			repo.SessionSpan{User: "a", JoinedAt: 1000, LeftAt: 50_000},
			repo.SessionSpan{User: "b", JoinedAt: 2000, LeftAt: 60_000},
		), 48_000},
		{"reconnect gap deducted", spans(
			repo.SessionSpan{User: "a", JoinedAt: 1000, LeftAt: 10_000},
			repo.SessionSpan{User: "a", JoinedAt: 13_000, LeftAt: 20_000},
			repo.SessionSpan{User: "b", JoinedAt: 2000, LeftAt: 20_000},
		), (10_000 - 2000) + (20_000 - 13_000)},
		{"tombstone and an isolated party have no overlap", spans(
			repo.SessionSpan{User: "a", JoinedAt: 0, LeftAt: 5000}, // a tombstone where left arrived first
			repo.SessionSpan{User: "b", JoinedAt: 1000},
		), 0},
		{"a leave time later than the terminal state is truncated to the terminal state", spans(
			repo.SessionSpan{User: "a", JoinedAt: 1000, LeftAt: ended + 9999},
			repo.SessionSpan{User: "b", JoinedAt: 2000},
		), ended - 2000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := presenceIntervals(tc.spans, "a", ended)
			b := presenceIntervals(tc.spans, "b", ended)
			if got := overlapMS(a, b); got != tc.want {
				t.Fatalf("want %d, got %d", tc.want, got)
			}
		})
	}
}

// When session data is missing it falls back to the difference of state times; group and not-connected calls are always 0.
func TestTalkDurationFallbacks(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()

	// A 1v1 call without any session row (missing data): falls back to EndedAt-ConnectedAt.
	c := &call.Call{CallID: "no-such-call", CallType: call.CallTypeOneToOne,
		ConnectedAt: 1000, EndedAt: 61_000}
	if got := f.svc.talkDurationMS(ctx, c); got != 60_000 {
		t.Fatalf("missing data should fall back to the difference of state times: want 60000, got %d", got)
	}
	// Not connected is always 0.
	c.ConnectedAt = 0
	if got := f.svc.talkDurationMS(ctx, c); got != 0 {
		t.Fatalf("not connected: want 0, got %d", got)
	}
	// Group calls have no duration.
	g := &call.Call{CallID: "g", CallType: call.CallTypeGroup, ConnectedAt: 1000, EndedAt: 2000}
	if got := f.svc.talkDurationMS(ctx, g); got != 0 {
		t.Fatalf("group: want 0, got %d", got)
	}
}

// Regression of a race: the terminal state of /end must persist ended_at at that very moment: the Nostr publish task and
// the BackfillEndedAt of meeting.ended race, and publishing almost always comes first; with ended_at dangling the
// duration gate (EndedAt <= ConnectedAt) always judges 0, and every record of a connected and hung-up call would have duration 0.
func TestEndCallStampsEndedAtBeforePublishRace(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	callID, caller, _ := connectDM(t, f)

	f.clock.Advance(9 * time.Second)
	if _, bizErr := f.svc.EndCall(ctx, Actor{caller, "dc"}, callID); bizErr != nil {
		t.Fatalf("end: %+v", bizErr)
	}

	c := f.call(t, callID)
	if c.EndedAt <= 0 {
		t.Fatal("the terminal state of /end must write ended_at at that moment and not wait for the meeting.ended backfill")
	}
	// Publishing within the window before meeting.ended arrives must also carry a duration (the gate must not be broken by 0).
	if got := f.svc.talkDurationMS(ctx, c); got < 8500 || got > 9500 {
		t.Fatalf("the duration published before the backfill arrives should be about 9s, got %dms", got)
	}
}
