package response

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	gci18n "github.com/MosaviOrg/Mosavi-Go-Common/i18n"
	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
)

// The msg of a failure envelope is always rendered in the language of the requester UA: codes with a dedicated text use it,
// the others use the generic error text with the error code appended; a missing entry falls back to the key.
func TestFailureMsgIsLocalized(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"version":   "v1",
			"languages": []map[string]any{{"code": "zh", "enabled": true}, {"code": "en", "enabled": true}},
			"entries": map[string]map[string]string{
				"call_caller_busy_full_tip": {"zh": "对方正在通话中，请稍后再拨", "en": "The other party is on a call"},
				// cms stores a literal \n
				"universal_fallback_action_failed_with_error_code_tip": {"zh": `操作失败，请稍后再试。\n错误码：`},
			},
		})
	}))
	defer srv.Close()
	client := gci18n.New(gci18n.WithSource(srv.URL))
	if err := client.Refresh(t.Context()); err != nil {
		t.Fatalf("refresh bundle: %v", err)
	}
	UseI18n(client)
	t.Cleanup(func() { UseI18n(nil) })

	msgOf := func(lang string, write func(*gin.Context)) string {
		gin.SetMode(gin.TestMode)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/calls", nil)
		c.Request.Header.Set("User-Agent", "Version/1.9.4 OS/ios Language/"+lang+" AppName/Mosavi")
		write(c)
		var body struct {
			Msg string `json:"msg"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &body)
		return body.Msg
	}
	errOf := func(code xerror.Code) func(*gin.Context) {
		return func(c *gin.Context) { Error(c, xerror.Errf(code, "internal diag")) }
	}

	for _, tc := range []struct {
		name, lang, want string
		write            func(*gin.Context)
	}{
		{"dedicated text, Chinese", "zh-Hans", "对方正在通话中，请稍后再拨", errOf(xerror.CodeCalleeBusy)},
		{"dedicated text, English", "en", "The other party is on a call", errOf(xerror.CodeCalleeBusy)},
		{"no dedicated text -> generic error + error code", "zh-Hans", "操作失败，请稍后再试。\n错误码：8601", errOf(xerror.CodeCallerBusy)},
		{"middlewares render the same way", "zh-Hans", "操作失败，请稍后再试。\n错误码：8404",
			func(c *gin.Context) { AbortWith(c, xerror.CodeMissingPubkey, "missing Pubkey") }},
		{"not registered in cms -> falls back to the key", "zh-Hans", "universal_group_chat_not_member_toast",
			errOf(xerror.CodeNotGroupMember)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := msgOf(tc.lang, tc.write); got != tc.want {
				t.Fatalf("msg: want %q, got %q", tc.want, got)
			}
		})
	}

	UseI18n(nil)
	if got := msgOf("zh-Hans", errOf(xerror.CodeCallRateLimited)); got != "call_rate_limited_tip" {
		t.Fatalf("without i18n injected it falls back to the key, got %q", got)
	}
}

// 8601 / 8610 first use dedicated texts (call_self_busy_tip / call_state_changed_tip),
// and when cms has not registered them they fall back to the generic error + error code (the same as before the change, never exposing a raw key to the user).
func TestPreferredToastKeyFallsBackToGeneric(t *testing.T) {
	bundle := func(entries map[string]map[string]string) *gci18n.Client {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version":   "v1",
				"languages": []map[string]any{{"code": "zh", "enabled": true}, {"code": "en", "enabled": true}},
				"entries":   entries,
			})
		}))
		t.Cleanup(srv.Close)
		client := gci18n.New(gci18n.WithSource(srv.URL))
		if err := client.Refresh(t.Context()); err != nil {
			t.Fatalf("refresh bundle: %v", err)
		}
		return client
	}
	msgOf := func(code xerror.Code, lang string) string {
		gin.SetMode(gin.TestMode)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/calls", nil)
		c.Request.Header.Set("User-Agent", "Version/1.9.4 OS/android Language/"+lang+" AppName/OtherApp")
		Error(c, xerror.Errf(code, "internal diag"))
		var body struct {
			Msg string `json:"msg"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &body)
		return body.Msg
	}
	t.Cleanup(func() { UseI18n(nil) })
	generic := map[string]string{"zh": `操作失败，请稍后再试。\n错误码：`, "en": "Action failed. Please try again later."}

	// Registered: the dedicated text is used, without the error code appended.
	UseI18n(bundle(map[string]map[string]string{
		"call_self_busy_tip":                                   {"zh": "你正在通话中，请结束当前通话后再拨", "en": "You're already in a call."},
		"call_state_changed_tip":                               {"zh": "通话已结束或状态已变化", "en": "This call has ended or changed."},
		"universal_fallback_action_failed_with_error_code_tip": generic,
	}))
	for _, tc := range []struct {
		code       xerror.Code
		lang, want string
	}{
		{xerror.CodeCallerBusy, "zh-Hans", "你正在通话中，请结束当前通话后再拨"},
		{xerror.CodeCallerBusy, "en", "You're already in a call."},
		{xerror.CodeCallStateInvalid, "en", "This call has ended or changed."},
	} {
		if got := msgOf(tc.code, tc.lang); got != tc.want {
			t.Fatalf("code %d %s: want %q, got %q", tc.code, tc.lang, tc.want, got)
		}
	}

	// Not registered: falls back to the generic error + error code.
	UseI18n(bundle(map[string]map[string]string{"universal_fallback_action_failed_with_error_code_tip": generic}))
	if got := msgOf(xerror.CodeCallerBusy, "en"); got != "Action failed. Please try again later.8601" {
		t.Fatalf("unregistered key must fall back to generic, got %q", got)
	}
	if got := msgOf(xerror.CodeCallStateInvalid, "zh-Hans"); got != "操作失败，请稍后再试。\n错误码：8610" {
		t.Fatalf("unregistered key must fall back to generic, got %q", got)
	}

	// All missing / not injected: falls back to the generic key (the same as before the change) and the dedicated key is not exposed.
	UseI18n(nil)
	if got := msgOf(xerror.CodeCallerBusy, "en"); got != "universal_fallback_action_failed_with_error_code_tip" {
		t.Fatalf("no i18n: want generic key, got %q", got)
	}
}
