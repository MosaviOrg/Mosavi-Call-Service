package router

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
)

// When basic.PathPrefix is configured, the webhook group (including /health) and /api/v1 are both mounted under the prefix;
// when it is not configured the paths are the same as before.
func TestGroupsHonourPathPrefix(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, prefix := range []string{"", "/chat-callsvc-stream"} {
		r := gin.New()
		cfg := config.Env{Basic: config.Basic{PathPrefix: prefix}}
		NewWebhookGroup(r, cfg).GET("/health", func(c *gin.Context) { c.String(http.StatusOK, "ok") })
		NewAPIV1Group(r, cfg).GET("/ping", func(c *gin.Context) { c.String(http.StatusOK, "pong") })

		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, prefix+"/health", nil))
		if w.Code != http.StatusOK {
			t.Errorf("prefix %q: GET %s/health = %d", prefix, prefix, w.Code)
		}
		routes := map[string]bool{}
		for _, ri := range r.Routes() {
			routes[ri.Path] = true
		}
		if !routes[prefix+"/api/v1/ping"] {
			t.Errorf("prefix %q: /api/v1 group not under prefix, routes=%v", prefix, routes)
		}
	}
}

// A handler panic also returns a failure envelope (8501), not an HTTP 500 with an empty body: the client parses {code,msg,data}.
func TestAPIV1PanicReturnsEnvelope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	NewAPIV1Group(r, config.Env{}).GET("/boom", func(*gin.Context) { panic("boom") })

	req := httptest.NewRequest(http.MethodGet, "/api/v1/boom", nil)
	req.Header.Set("Pubkey", strings.Repeat("a", 64))
	req.Header.Set("Device-Id", "d1")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	var env struct {
		Code int             `json:"code"`
		Msg  string          `json:"msg"`
		Data json.RawMessage `json:"data"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &env) != nil || env.Code != 8501 || env.Data == nil {
		t.Fatalf("got HTTP %d %s, want 200 + {code:8501,...}", w.Code, w.Body.String())
	}
}
