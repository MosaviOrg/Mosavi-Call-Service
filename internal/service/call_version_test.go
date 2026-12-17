package service

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// The client version plays no part in calls: neither the caller's own User-Agent nor the versions the callee's devices
// report (Switchboard connections, push tokens) can refuse, filter or change a call. Every party is treated as a current client.

// anyVersionUAs are User-Agents that report a current, old, garbage or no client version.
var anyVersionUAs = []string{
	"Version/1.9.5 Build/179 OS/ios AppName/MosaviTest",
	"Version/0.0.1 Build/1 OS/android AppName/MosaviTest",
	"Version/not-a-version OS/ios",
	"Build/1 OS/ios AppName/MosaviTest",
	"",
}

// ctxWithUA is a request context whose caller sent ua.
func ctxWithUA(t *testing.T, ua string) *apicontext.ApiContext {
	t.Helper()
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/api/v1/calls", nil)
	if ua != "" {
		c.Request.Header.Set("User-Agent", ua)
	}
	return apicontext.NewApiContext(c)
}

// oldDevicesDirectory gives every user devices whose connections report old, garbage or no versions.
func oldDevicesDirectory(users ...string) *deviceDirectory {
	online := fakeUA{}
	push := map[string][]pushDevice{}
	for _, u := range users {
		online[u] = map[string]string{}
		for i, ua := range anyVersionUAs[1:] {
			online[u][string(rune('a'+i))+"-dev_2026-10-15T09:00:00Z"] = ua
		}
		push[u] = []pushDevice{{DeviceID: "offline-dev", OS: "android"}}
	}
	return &deviceDirectory{online: online, push: fakePush{enabled: true, data: push}, now: unixNow}
}

// 1v1: whatever version the caller reports and whatever versions the callee's devices report, the call is created and
// the callee is rung.
func TestDMIgnoresClientVersions(t *testing.T) {
	f := newFixture(t, nil)
	for _, ua := range anyVersionUAs {
		a, b := randHex(t), randHex(t)
		f.svc.devices = oldDevicesDirectory(a, b)
		before := len(f.sink.byCmd(CmdIncoming))
		res, bizErr := f.svc.CreateCall(ctxWithUA(t, ua), Actor{a, "da"}, ChatTypeDM, b, false, nil)
		if bizErr != nil || res.Data["callId"] == nil {
			t.Fatalf("caller UA %q: the call must be created, got %+v", ua, bizErr)
		}
		f.joinedFact(t, res.Data["callId"].(string), a, "s-"+a[:6]) // the caller joins -> the callee rings
		if got := len(f.sink.byCmd(CmdIncoming)); got <= before {
			t.Fatalf("caller UA %q: the callee must be rung", ua)
		}
	}
}

// Group start and invitation during a call: every selected member is invited, whatever versions their devices report,
// and the responses carry no version-related list.
func TestGroupIgnoresClientVersions(t *testing.T) {
	owner, m1, m2, m3 := randHex(t), randHex(t), randHex(t), randHex(t)
	group := randHex(t)
	f := newFixture(t, map[string][]string{group: {owner, m1, m2, m3}})
	f.svc.devices = oldDevicesDirectory(owner, m1, m2, m3)

	res, be := f.svc.CreateCall(ctxWithUA(t, anyVersionUAs[1]), Actor{owner, "do"}, ChatTypeGroup, group, false, []string{m1, m2})
	if be != nil {
		t.Fatalf("group start must succeed: %+v", be)
	}
	if _, ok := res.Data["incompatibleMembers"]; ok {
		t.Fatalf("the group response must not carry incompatibleMembers: %+v", res.Data)
	}
	callID := res.Data["callId"].(string)
	invs, err := f.svc.InviteRepo.ListValid(apicontext.New(), nil, callID, f.clock.Now())
	if err != nil || len(invs) != 2 {
		t.Fatalf("both members must get an invitation row, got %+v err=%v", invs, err)
	}
	f.joinedFact(t, callID, owner, "s-owner")

	r, be := f.svc.InviteCallMembers(ctxWithUA(t, ""), Actor{owner, "do"}, callID, []string{m3})
	if be != nil {
		t.Fatalf("invitation must succeed: %+v", be)
	}
	if _, ok := r.Data["incompatibleMembers"]; ok {
		t.Fatalf("the invite response must not carry incompatibleMembers: %+v", r.Data)
	}
	invs, _ = f.svc.InviteRepo.ListValid(apicontext.New(), nil, callID, f.clock.Now())
	var invited []string
	for _, inv := range invs {
		invited = append(invited, inv.InviteePubkey)
	}
	if !sameSet(invited, []string{m1, m2, m3}) {
		t.Fatalf("m1, m2 and m3 must all be invited, got %v", invited)
	}
}

// EV-007 carries a code: for a 1v1 incoming call that is busy, voice is 3 and video is 4.
func TestBusyToastCarriesCode(t *testing.T) {
	f := newFixture(t, nil)
	ctx := apicontext.New()
	a, b, c, d := randHex(t), randHex(t), randHex(t), randHex(t)
	if _, be := f.svc.CreateCall(ctx, Actor{a, "da"}, ChatTypeDM, b, false, nil); be != nil {
		t.Fatalf("first create: %+v", be)
	}
	_, _ = f.svc.CreateCall(ctx, Actor{c, "dc"}, ChatTypeDM, b, false, nil)
	_, _ = f.svc.CreateCall(ctx, Actor{d, "dd"}, ChatTypeDM, b, true, nil)
	toasts := f.sink.byCmd(CmdToast)
	if len(toasts) != 2 || toasts[0].Event.Data["code"] != 3 || toasts[1].Event.Data["code"] != 4 {
		t.Fatalf("busy code is 3 for voice and 4 for video, got %+v", toasts)
	}
}
