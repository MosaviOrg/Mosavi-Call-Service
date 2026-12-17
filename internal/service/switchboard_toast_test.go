package service

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	gci18n "github.com/MosaviOrg/Mosavi-Go-Common/i18n"
)

// Text events (EV-007) add toastText in the **recipient's** language: the language comes from the UA of the recipient's WS connection,
// not the caller's. toastText is always present: when no UA can be obtained the default language en is used, and when i18n is not connected / the entry is not in the
// bundle the built-in text is used, but a key is never sent out as text.
func TestToastDataForLocalizesByRecipientUA(t *testing.T) {
	const key = "call_callee_voice_request_message"
	zh, en := "%@ 请求语音通话", "%@ is requesting a voice call"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"version":   "v1",
			"languages": []map[string]any{{"code": "zh", "enabled": true}, {"code": "en", "enabled": true}},
			"entries":   map[string]map[string]string{key: {"zh": zh, "en": en}},
		})
	}))
	defer srv.Close()

	client := gci18n.New(gci18n.WithSource(srv.URL))
	if err := client.Refresh(t.Context()); err != nil {
		t.Fatalf("refresh bundle: %v", err)
	}
	s := &SwitchboardHelperService{i18n: client}
	data := map[string]any{"callId": "c1", "toastKey": key,
		"params": map[string]any{"callerPubkey": "abc"}}

	ua := func(lang string) string {
		return "Version/1.9.2 OS/ios Language/" + lang + " AppName/Mosavi"
	}

	for _, tc := range []struct{ name, ua, want string }{
		{"Simplified Chinese", ua("zh-Hans"), zh},
		{"English", ua("en"), en},
		// Traditional is normalized to zh-hk, the bundle has no such language -> the fallback chain lands on en.
		{"Traditional Chinese falls back to en", ua("zh-Hant"), en},
		// A language that cannot be recognized -> defaultLang (en).
		{"unknown language falls to the default", ua("ko"), en},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := s.toastDataFor(data, tc.ua)
			if got["toastText"] != tc.want {
				t.Fatalf("toastText: want %q, got %v", tc.want, got["toastText"])
			}
			// The placeholders must be kept as they are: XX is a nickname, and the server has only the pubkey and cannot fill it in.
			if got["toastKey"] != key || got["params"] == nil {
				t.Fatalf("toastKey / params must be kept together (the client fills the placeholders from them): %+v", got)
			}
		})
	}

	// The recipient's UA cannot be obtained (the connection metadata has expired) -> the default language en.
	if got := s.toastDataFor(data, "")["toastText"]; got != en {
		t.Fatalf("the default language should be taken when there is no UA: got %v", got)
	}
	// i18n not connected / the entry is not in the bundle -> the built-in text.
	if got := (&SwitchboardHelperService{}).toastDataFor(data, ua("zh-Hans"))["toastText"]; got != toastFallbackTexts[key] {
		t.Fatalf("the built-in text should be taken when i18n is not enabled: got %v", got)
	}
	// A key without a built-in text still has the field (an empty string), and a key must never be sent out as text.
	missing := map[string]any{"toastKey": "call_no_such_key"}
	if got, ok := s.toastDataFor(missing, ua("zh-Hans"))["toastText"]; !ok || got != "" {
		t.Fatalf("unknown key: toastText should be an empty string, got %v (present=%t)", got, ok)
	}
	// The original payload must not be rewritten in place (the same Data is sent to several recipients).
	if _, ok := data["toastText"]; ok {
		t.Fatal("a copy must be returned and the caller's payload must not be polluted")
	}
}

// Every toast key that is sent down must have a built-in text, otherwise toastText would be an empty string when i18n lacks the entry.
func TestToastFallbackTextsCoverAllKeys(t *testing.T) {
	for key := range toastCodes {
		if toastFallbackTexts[key] == "" {
			t.Errorf("toast key %q has no built-in text", key)
		}
	}
}
