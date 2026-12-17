package service

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// Scenario: when a joined-hint activates the call early from a snapshot, the caller's session
// is not yet persisted (only the webhook writes it), so the banner members[] of the activation frame does not contain the caller; about 400ms later the webhook
// arrives and adds one more, and the client redrawing from the full list flickers. After the fix: before activation the people in the room in the snapshot are synthesized into sessions,
// the first banner already contains the caller, and the webhook of the same session that follows is a pure duplicate delivery and no second banner is sent.
func TestHintActivationBannerIncludesCaller(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)

	// The SDK has joined but the webhook has not arrived: the snapshot can see the caller (the identity is truncated to 36 characters by the provider).
	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists: true, TakenAt: f.clock.Now(),
		Participants: []mediaprovider.Participant{{UserID: owner[:36], Session: "s-owner", JoinedAt: f.clock.Now()}},
	}
	f.prov.mu.Unlock()

	if _, bizErr := f.svc.JoinedHint(ctx, Actor{owner, "do"}, callID); bizErr != nil {
		t.Fatalf("joined-hint: %+v", bizErr)
	}
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("a hint verifying presence in the room should activate, got %s", c.State)
	}
	banners := f.sink.byCmd(CmdGroupBanner)
	if len(banners) != 1 {
		t.Fatalf("activation should send exactly one banner, got %d", len(banners))
	}
	raw, _ := json.Marshal(banners[0].Event.Data)
	if !strings.Contains(string(raw), `"userPubkey":"`+owner+`","status":"already_in_room"`) &&
		!strings.Contains(string(raw), `"status":"already_in_room","userPubkey":"`+owner+`"`) {
		t.Fatalf("the list of the activation frame must contain the caller (already_in_room): %s", raw)
	}
	if !hasMember(banners[0].Event, m1, memberRinging) {
		t.Fatalf("the invitee should be ringing: %s", raw)
	}
	verAfterHint := banners[0].Event.StateVersion

	// The webhook that arrives afterwards: the same session -> a pure duplicate delivery, it must not send another banner or bump the version.
	f.joinedFact(t, callID, owner, "s-owner")
	if got := len(f.sink.byCmd(CmdGroupBanner)); got != 1 {
		t.Fatalf("the webhook of the same session is a duplicate delivery and must not send another banner, got %d", got)
	}
	if c := f.call(t, callID); c.StateVersion != verAfterHint {
		t.Fatalf("a duplicate delivery must not bump the version: %d -> %d", verAfterHint, c.StateVersion)
	}
}

// The deadline path (first-join expiry + the snapshot sees the person) also synthesizes the session first and then activates.
func TestDeadlineActivationBannerIncludesCaller(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1})
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.prov.mu.Lock()
	f.prov.presence[callID] = mediaprovider.Presence{
		RoomExists: true, TakenAt: f.clock.Now(),
		Participants: []mediaprovider.Participant{{UserID: owner[:36], Session: "s-owner", JoinedAt: f.clock.Now()}},
	}
	f.prov.mu.Unlock()

	f.clock.Advance(21 * time.Second) // past first_join 20s
	f.svc.scanOnce(ctx)
	if c := f.call(t, callID); c.State != call.StateActive {
		t.Fatalf("a snapshot seeing the person on expiry should activate, got %s", c.State)
	}
	banners := f.sink.byCmd(CmdGroupBanner)
	if len(banners) == 0 || !hasMember(banners[len(banners)-1].Event, owner, memberInRoom) {
		t.Fatalf("the list of the activation frame must contain the caller: %+v", banners)
	}
}
