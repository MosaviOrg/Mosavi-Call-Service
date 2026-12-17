package service

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// The service layer carries provider-specific data only as additions: the credential response has two more fields, room creation passes
// the members and media form, and a group invitation is followed by an optional pre-registration. This pins the additions and also pins that the old fields are unchanged.

// Credential response: when the adapter gives Provider / Config, mediaProvider / mediaConfig are sent down as they are,
// and roomUrl / token remain non-empty (clients that do not use the provider fields read these two).
func TestCredentialCarriesMediaProviderFields(t *testing.T) {
	f := newFixture(t, nil)
	f.prov.credProvider = mediaprovider.ProviderStream
	f.prov.credConfig = map[string]any{"apiKey": "k", "callType": "my_call", "callId": "x"}
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{randHex(t), "d"}, ChatTypeDM, randHex(t), false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	var raw map[string]any
	if err := json.Unmarshal(res.Raw, &raw); err != nil {
		t.Fatal(err)
	}
	if raw["mediaProvider"] != "stream" {
		t.Fatalf("mediaProvider = %v", raw["mediaProvider"])
	}
	mc, _ := raw["mediaConfig"].(map[string]any)
	if mc["apiKey"] != "k" || mc["callType"] != "my_call" {
		t.Fatalf("mediaConfig = %v", raw["mediaConfig"])
	}
	if raw["roomUrl"] == "" || raw["token"] == "" || raw["roomUrl"] == nil || raw["token"] == nil {
		t.Fatalf("roomUrl / token must stay non-empty: %v", raw)
	}
}

// When the adapter gives none (e.g. a test double / an old implementation) the two fields do not appear: an empty string is not sent, so the client cannot misjudge the provider.
func TestCredentialOmitsEmptyMediaProviderFields(t *testing.T) {
	f := newFixture(t, nil)
	res, bizErr := f.svc.CreateCall(apicontext.New(), Actor{randHex(t), "d"}, ChatTypeDM, randHex(t), false, nil)
	if bizErr != nil {
		t.Fatalf("create: %+v", bizErr)
	}
	if _, ok := res.Data["mediaProvider"]; ok {
		t.Fatalf("empty provider must be omitted: %v", res.Data)
	}
	if _, ok := res.Data["mediaConfig"]; ok {
		t.Fatalf("empty config must be omitted: %v", res.Data)
	}
}

// Room creation carries the known members and media form (Stream pre-registers users from the members).
func TestCreateRoomSpecCarriesMembers(t *testing.T) {
	owner, m1, m2 := randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2}})
	ctx := apicontext.New()

	caller, callee := randHex(t), randHex(t)
	if _, bizErr := f.svc.CreateCall(ctx, Actor{caller, "d"}, ChatTypeDM, callee, true, nil); bizErr != nil {
		t.Fatalf("dm create: %+v", bizErr)
	}
	if _, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2}); bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	f.prov.mu.Lock()
	specs := append([]mediaprovider.RoomSpec(nil), f.prov.specs...)
	f.prov.mu.Unlock()
	if len(specs) != 2 {
		t.Fatalf("want 2 CreateRoom calls, got %d", len(specs))
	}
	if !specs[0].IsVideo || !sameSet(specs[0].Members, []string{caller, callee}) {
		t.Fatalf("dm spec = %+v", specs[0])
	}
	if specs[1].IsVideo || !sameSet(specs[1].Members, []string{owner, m1, m2}) || specs[1].Members[0] != owner {
		t.Fatalf("group spec = %+v", specs[1])
	}
}

// provisioningProvider adds a Provisioner to fakeProvider (simulating Stream).
type provisioningProvider struct {
	*fakeProvider
	mu    sync.Mutex
	calls [][]string
	room  mediaprovider.RoomRef
	video bool
}

func (p *provisioningProvider) Provision(_ *apicontext.ApiContext, room mediaprovider.RoomRef, isVideo bool, users []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, users)
	p.room, p.video = room, isVideo
	return nil
}

// Mid-call group invitation: after the commit the new invitees are pre-registered (asynchronously, without affecting the response); a provider that does not implement Provisioner is unaffected.
func TestInviteProvisionsInvitees(t *testing.T) {
	owner, m1 := randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1}})
	pp := &provisioningProvider{fakeProvider: f.prov}
	f.svc.provider = pp
	ctx := apicontext.New()

	res, bizErr := f.svc.CreateCall(ctx, Actor{owner, "do"}, ChatTypeGroup, group, true, nil)
	if bizErr != nil {
		t.Fatalf("group create: %+v", bizErr)
	}
	callID := res.Data["callId"].(string)
	f.joinedFact(t, callID, owner, "s-owner")
	if _, bizErr := f.svc.InviteCallMembers(ctx, Actor{owner, "do"}, callID, []string{m1}); bizErr != nil {
		t.Fatalf("invite: %+v", bizErr)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		pp.mu.Lock()
		n := len(pp.calls)
		pp.mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	pp.mu.Lock()
	defer pp.mu.Unlock()
	if len(pp.calls) != 1 || len(pp.calls[0]) != 1 || pp.calls[0][0] != m1 {
		t.Fatalf("provision calls = %v", pp.calls)
	}
	if pp.room.Name != callID || pp.room.URL == "" || !pp.video {
		t.Fatalf("provision room = %+v video=%v", pp.room, pp.video)
	}
}
