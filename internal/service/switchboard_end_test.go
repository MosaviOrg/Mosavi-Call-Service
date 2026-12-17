package service

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	gci18n "github.com/MosaviOrg/Mosavi-Go-Common/i18n"
	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"
	"github.com/MosaviOrg/Mosavi-Go-Common/shardlease"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// Verifies the actual outbound payloads: the end notice is rendered in the recipient's language, the key is not sent out, and an ordinary end carries no notice.
func TestSendEndWithLocalizedReason(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"version":   "v1",
			"languages": []map[string]any{{"code": "zh", "enabled": true}, {"code": "en", "enabled": true}},
			"entries": map[string]map[string]string{
				"call_timeout_retry_tip": {"zh": "呼叫超时，请重试", "en": "Call timed out. Please try again."},
			},
		})
	}))
	defer srv.Close()
	i18nClient := gci18n.New(gci18n.WithSource(srv.URL))
	if err := i18nClient.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	client := newStreamClient(t, "")
	if err := shardlease.EnsureStreams(t.Context(), client.switchboardRedis.Stream, pushstream.Prefix, pushstream.Group, pushstream.Shards); err != nil {
		t.Fatal(err)
	}
	// A PushServer without a push base URL configured: offline targets skip the push directly (in production it is injected by fx and is never nil).
	helper := &SwitchboardHelperService{switchboardClient: client, i18n: i18nClient,
		pushServer: NewPushServer(config.Env{}, nil, nil)}
	for i, tc := range []struct {
		name, lang, key, want string
		noI18n                bool
	}{
		{"Chinese", "zh-Hans", endReasonTimeoutRetryKey, "呼叫超时，请重试", false},
		{"English", "en", endReasonTimeoutRetryKey, "Call timed out. Please try again.", false},
		{"no UA defaults to English", "", endReasonTimeoutRetryKey, "Call timed out. Please try again.", false},
		{"missing entry falls back", "en", "missing_key", "Call timed out. Please try again.", false},
		{"i18n not configured falls back", "en", endReasonTimeoutRetryKey, "Call timed out. Please try again.", true},
		{"other end scenarios", "en", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pk := fmt.Sprintf("%064x", i+1)
			if err := client.switchboardRedis.Stream.HSet(t.Context(), pushstream.RouteKey(pk), "gw-1", "1").Err(); err != nil {
				t.Fatal(err)
			}
			if tc.lang != "" {
				client.switchboardRedis.Client.SAdd(fmt.Sprintf(switchboardPubkeyKeyFmt, pk), devA1)
				client.switchboardRedis.Client.HSet(fmt.Sprintf(switchboardConnKeyFmt, pk, devA1),
					"user_agent", "Version/1.9.2 OS/ios Language/"+tc.lang+" AppName/Mosavi")
			}
			helper.i18n = i18nClient
			if tc.noI18n {
				helper.i18n = nil
			}
			event := evEnd(&call.Call{CallID: "c1", CallType: call.CallTypeGroup}, call.StateEnded, 2, 1000, snapView{})
			event.EndReasonKey = tc.key
			if err := helper.SendSwitchboardNotification(Delivery{Targets: []string{pk}, Event: event, Ctx: apicontext.New()}); err != nil {
				t.Fatal(err)
			}
			messages := xrangeFor(t, client.switchboardRedis.Stream, pk)
			if len(messages) != 1 {
				t.Fatalf("want one end event, got %d", len(messages))
			}
			var frame struct {
				Data Event `json:"data"`
			}
			if err := json.Unmarshal(messages[0].Payload, &frame); err != nil {
				t.Fatal(err)
			}
			got, present := frame.Data.Data["endReason"]
			if (tc.key == "" && present) || (tc.key != "" && got != tc.want) {
				t.Fatalf("endReason = %v (present=%t), want %q", got, present, tc.want)
			}
			if frame.Data.Cmd != CmdEnd || frame.Data.Data["state"] != string(call.StateEnded) || frame.Data.Data["stateVersion"] != float64(2) {
				t.Fatalf("end event lost state: %+v", frame.Data)
			}
			if _, ok := event.Data["endReason"]; ok {
				t.Fatal("localization must not mutate the shared event")
			}
			if strings.Contains(string(messages[0].Payload), "EndReasonKey") || (tc.key != "" && strings.Contains(string(messages[0].Payload), tc.key)) {
				t.Fatalf("internal localization key must not be sent: %s", messages[0].Payload)
			}
		})
	}
}

// The outlet is the WS call.end. Verifies the actual outbound payloads: the caller's data carries calleeNotAlerted: true and the callee's does not,
// neither carries endReason (no text is sent); a plain timeout without the mark has no such field on either side (false is never written).
func TestSendEndCalleeNotAlertedOnWire(t *testing.T) {
	client := newStreamClient(t, "")
	if err := shardlease.EnsureStreams(t.Context(), client.switchboardRedis.Stream, pushstream.Prefix, pushstream.Group, pushstream.Shards); err != nil {
		t.Fatal(err)
	}
	helper := &SwitchboardHelperService{switchboardClient: client, pushServer: NewPushServer(config.Env{}, nil, nil)}
	for i, tc := range []struct {
		name string
		mark bool
	}{{"every device not alerted and quota taken", true}, {"plain timeout / rate-limited", false}} {
		t.Run(tc.name, func(t *testing.T) {
			caller, callee := fmt.Sprintf("%064x", 0x5a0+2*i), fmt.Sprintf("%064x", 0x5a1+2*i)
			for _, pk := range []string{caller, callee} {
				if err := client.switchboardRedis.Stream.HSet(t.Context(), pushstream.RouteKey(pk), "gw-1", "1").Err(); err != nil {
					t.Fatal(err)
				}
			}
			c := &call.Call{CallID: fmt.Sprintf("call-w%d", i), CallType: call.CallTypeOneToOne, State: call.StateRinging,
				CallerPubkey: caller, CalleePubkey: callee}
			var p pending
			addDMEndCallerMark(&p, c, call.StateMissed, 2, 1000, "", tc.mark)
			for _, d := range p.items {
				if d.Event.Cmd != CmdEnd { // missed-call notices / cancels go through push only, not WS
					continue
				}
				d.Ctx = apicontext.New()
				if err := helper.SendSwitchboardNotification(d); err != nil {
					t.Fatal(err)
				}
			}
			for pk, want := range map[string]bool{caller: tc.mark, callee: false} {
				messages := xrangeFor(t, client.switchboardRedis.Stream, pk)
				if len(messages) != 1 {
					t.Fatalf("each side should receive one call.end, got %d", len(messages))
				}
				var frame struct {
					Data Event `json:"data"`
				}
				if err := json.Unmarshal(messages[0].Payload, &frame); err != nil {
					t.Fatal(err)
				}
				v, present := frame.Data.Data["calleeNotAlerted"]
				if present != want || (present && v != true) {
					t.Fatalf("calleeNotAlerted = %#v (present=%t), want present=%t: %s", v, present, want, messages[0].Payload)
				}
				if _, has := frame.Data.Data["endReason"]; has || frame.Data.Cmd != CmdEnd || frame.Data.Data["state"] != string(call.StateMissed) {
					t.Fatalf("should be a MISSED call.end without endReason: %s", messages[0].Payload)
				}
			}
		})
	}
}
