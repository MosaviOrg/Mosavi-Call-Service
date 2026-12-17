package service

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// newQueryDevicesServer starts a fake push service: it records the pubkeys of every batch request and replies according to respond.
func newQueryDevicesServer(t *testing.T, respond func(pubkeys []string) map[string][]pushDevice) (*PushServer, *[][]string) {
	t.Helper()
	var mu sync.Mutex
	batches := &[][]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/queryDevices" || r.Method != http.MethodPost {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		raw, _ := io.ReadAll(r.Body)
		var body struct {
			Pubkeys []string `json:"pubkeys"`
		}
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		*batches = append(*batches, body.Pubkeys)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "msg": "", "data": respond(body.Pubkeys)})
	}))
	t.Cleanup(srv.Close)
	cfg := config.Env{}
	cfg.Moss = config.Moss{
		PushServiceBaseUrl: srv.URL,
		ApiRequestPubkey:   "pub",
		ApiRequestPrikey:   "ae6d18900e8b61e6132dd14bed2a05d8b818ca3ea9d519bf42c2638cfb0583bf",
		ApiRequestToken:    "tok",
	}
	return NewPushServer(cfg, nil, nil), batches
}

func TestQueryDevices_BatchesAndMergesResults(t *testing.T) {
	push, batches := newQueryDevicesServer(t, func(pks []string) map[string][]pushDevice {
		out := map[string][]pushDevice{}
		for _, pk := range pks {
			out[pk] = []pushDevice{{DeviceID: "d-" + pk[:4], OS: "ios"}}
		}
		return out
	})
	pubkeys := make([]string, 0, pushQueryDevicesBatch+1)
	for i := 0; i < pushQueryDevicesBatch+1; i++ {
		pubkeys = append(pubkeys, fmt.Sprintf("%064x", i+1))
	}
	got, err := push.QueryDevices(apicontext.New(), pubkeys)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(*batches) != 2 || len((*batches)[0]) != pushQueryDevicesBatch || len((*batches)[1]) != 1 {
		t.Fatalf("it should be batched by 200, got %d batches sizes=%v", len(*batches), []int{len((*batches)[0]), len((*batches)[1])})
	}
	if len(got) != len(pubkeys) || got[pubkeys[0]][0].DeviceID != "d-"+pubkeys[0][:4] {
		t.Fatalf("the result should merge both batches, got %d", len(got))
	}
}

func TestQueryDevices_DisabledAndRejected(t *testing.T) {
	if _, err := NewPushServer(config.Env{}, nil, nil).QueryDevices(apicontext.New(), []string{"a"}); err == nil {
		t.Fatal("an unconfigured base URL should return an error and must not silently return empty")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"code":4602,"msg":"too many pubkeys","data":null}`))
	}))
	t.Cleanup(srv.Close)
	cfg := config.Env{}
	cfg.Moss = config.Moss{PushServiceBaseUrl: srv.URL, ApiRequestPubkey: "pub",
		ApiRequestPrikey: "ae6d18900e8b61e6132dd14bed2a05d8b818ca3ea9d519bf42c2638cfb0583bf", ApiRequestToken: "tok"}
	if _, err := NewPushServer(cfg, nil, nil).QueryDevices(apicontext.New(), []string{"a"}); err == nil {
		t.Fatal("a non-zero business code should return an error")
	}
}

// ---- directory merging ----

type fakeUA map[string]map[string]string // pubkey -> field -> ua

func (f fakeUA) DeviceUserAgents(pk string) map[string]string { return f[pk] }

type fakePush struct {
	enabled bool
	data    map[string][]pushDevice
	err     error
}

func (f fakePush) queryDevicesEnabled() bool { return f.enabled }
func (f fakePush) QueryDevices(*apicontext.ApiContext, []string) (map[string][]pushDevice, error) {
	return f.data, f.err
}

const (
	uaIOS     = "Version/1.9.3 Build/1 OS/ios OSVersion/26.6.2 Device/iPhone14,6 Language/zh-Hans AppName/MosaviTest Environment/test"
	uaAndroid = "Version/1.8.5 Build/102 OS/android OSVersion/29 Device/901SO Language/zh-Hans AppName/MosaviTest"
)

func TestDevices_MergesOnlineAndPush(t *testing.T) {
	pk := "aa"
	dir := &deviceDirectory{
		online: fakeUA{pk: {"DEV-IOS_2026-09-17T01:00:00Z": uaIOS}},
		push: fakePush{enabled: true, data: map[string][]pushDevice{pk: {
			{DeviceID: "dev-ios", OS: "ios", UpdatedAt: 100},        // the same device, the online one prevails
			{DeviceID: "dev-android", OS: "android", UpdatedAt: 50}, // offline only
			{DeviceID: "", OS: "android", UpdatedAt: 10},            // old data without a deviceId
		}}},
		now: func() int64 { return 999 },
	}
	got, err := dir.Devices(apicontext.New(), []string{pk, "bb"})
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	devs := got[pk]
	if len(devs) != 3 {
		t.Fatalf("want 3 devices, got %+v", devs)
	}
	byID := map[string]Device{}
	for _, d := range devs {
		byID[d.DeviceID] = d
	}
	if d := byID["dev-ios"]; !d.Online || d.OS != "ios" || d.UpdatedAt != 999 {
		t.Errorf("an online device should prevail by its connection UA, with case / suffix merged: %+v", d)
	}
	if d := byID["dev-android"]; d.Online || d.OS != "android" || d.UpdatedAt != 50 {
		t.Errorf("an offline-only device should come from push_tokens: %+v", d)
	}
	if d, ok := byID[""]; !ok || d.OS != "android" {
		t.Errorf("old data without a deviceId should be kept: %+v", d)
	}
	if bb, ok := got["bb"]; !ok || len(bb) != 0 {
		t.Errorf("a pubkey that cannot be found should map to an empty slice, got %#v", got["bb"])
	}
}

// An absent or failing offline source must report an error: looking only at online devices would judge everyone who is not online right now as having "no device".
func TestDevices_NoOfflineSourceIsAnError(t *testing.T) {
	pk := "aa"
	online := fakeUA{pk: {"dev-android_x": uaAndroid}}
	for name, push := range map[string]fakePush{
		"not configured": {enabled: false},
		"query failed":   {enabled: true, err: fmt.Errorf("down")},
	} {
		if _, err := (&deviceDirectory{online: online, push: push, now: unixNow}).
			Devices(apicontext.New(), []string{pk}); err == nil {
			t.Fatalf("%s: must report an error, \"unknowable\" must not be treated as \"no device\"", name)
		}
	}
}
