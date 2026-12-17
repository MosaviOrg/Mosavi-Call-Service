package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/MosaviOrg/Mosavi-Go-Common/appnotice"
	"github.com/MosaviOrg/Mosavi-Go-Common/appnotice/debugapi"
	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
)

// Now that routes are self-registered by each controller instead of a central table, the HTTP surface must match api.yaml entry by entry.
// This asserts the complete route table: one route missing = an endpoint returns 404, one extra route = a hole outside the contract.
func TestRegisteredRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	apiV1 := r.Group("/api/v1")
	webhook := r.Group("")
	cfg := config.Env{}

	RegisterCall(Call{Route: apiV1, Config: cfg})
	RegisterCallGroup(CallGroup{Route: apiV1, Config: cfg})
	RegisterCallSync(CallSync{Route: apiV1, Config: cfg})
	RegisterMediaWebhook(MediaWebhook{Route: webhook, Translator: fakeTranslator{name: "stream"}})
	RegisterHealth(Health{Route: webhook})
	RegisterDebug(Debug{Route: apiV1, Config: cfg}) // not registered outside the debug environment

	var got []string
	for _, ri := range r.Routes() {
		got = append(got, ri.Method+" "+ri.Path)
	}
	sort.Strings(got)

	want := []string{
		"GET /api/v1/calls/active",
		"GET /health",
		"POST /api/v1/calls",
		"POST /api/v1/calls/:callId/accept",
		"POST /api/v1/calls/:callId/end",
		"POST /api/v1/calls/:callId/invite",
		"POST /api/v1/calls/:callId/joined-hint",
		"POST /api/v1/calls/:callId/ring-status",
		"POST /hooks/stream",
	}
	if len(got) != len(want) {
		t.Fatalf("route count: want %d, got %d\n%v", len(want), len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("route[%d]: want %q, got %q\nall: %v", i, want[i], got[i], got)
		}
	}
}

// The debug endpoints are registered only when basic.Env = debug and do not exist in release.
func TestDebugRoutesOnlyInDebugEnv(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for env, want := range map[string]bool{"debug": true, "release": false, "local": false, "": false, "DEBUG": false} {
		r := gin.New()
		RegisterDebug(Debug{Route: r.Group("/api/v1"), Config: config.Env{Basic: config.Basic{Env: env}}})
		got := false
		for _, ri := range r.Routes() {
			got = got || ri.Method+" "+ri.Path == "POST /api/v1/debug/notice"
		}
		if got != want || len(r.Routes()) > 1 {
			t.Errorf("env %q: routes %v, want debug route %v", env, r.Routes(), want)
		}
	}
}

type recordingNoticeSender struct{ to []appnotice.Target }

func (s *recordingNoticeSender) SendChatMessage(_ context.Context, to appnotice.Target, _ appnotice.ChatMessage) (appnotice.Delivery, error) {
	s.to = append(s.to, to)
	return appnotice.Delivery{Online: true}, nil
}

// The debug notice reaches only the caller: the app shows it as a server-authored system message in the named
// conversation, so a caller naming another user must never get it delivered.
func TestDebugNoticeOnlyReachesTheCaller(t *testing.T) {
	gin.SetMode(gin.TestMode)
	caller := strings.Repeat("c1", 32)
	other := strings.Repeat("d2", 32)
	post := func(s *recordingNoticeSender, body string) *httptest.ResponseRecorder {
		r := gin.New()
		r.POST("/api/v1/debug/notice", debugNoticeHandler(s))
		req := httptest.NewRequest(http.MethodPost, "/api/v1/debug/notice", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Pubkey", caller)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w
	}

	for _, target := range []string{other, strings.ToUpper(other)} {
		s := &recordingNoticeSender{}
		w := post(s, `{"chatMessage":{"chatId":"`+caller+`","content":"x","targetPubkey":"`+target+`"}}`)
		if len(s.to) != 0 || w.Header().Get(debugapi.HeaderChatMessage) == "online" {
			t.Fatalf("target %s: delivered %v (header %q, body %s)", target[:4], s.to, w.Header().Get(debugapi.HeaderChatMessage), w.Body.String())
		}
	}

	for _, body := range []string{
		`{"chatMessage":{"chatId":"g1","content":"x"}}`,
		`{"chatMessage":{"chatId":"g1","content":"x","targetPubkey":"` + strings.ToUpper(caller) + `"}}`,
	} {
		s := &recordingNoticeSender{}
		w := post(s, body)
		if len(s.to) != 1 || !strings.EqualFold(s.to[0].Pubkey, caller) || w.Header().Get(debugapi.HeaderChatMessage) != "online" {
			t.Fatalf("%s: delivered %v (header %q, body %s)", body, s.to, w.Header().Get(debugapi.HeaderChatMessage), w.Body.String())
		}
	}
}

// A load balancer target group only looks at the status code: if the route is registered but returns non-2xx, the task never becomes healthy.
// So besides the route table above, the endpoint is called once here to check the actual response.
func TestHealthReturns200(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	RegisterHealth(Health{Route: r.Group("")})

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health", nil))

	if w.Code != http.StatusOK {
		t.Fatalf("health check must return 200 (load balancer matcher 200-299), got %d", w.Code)
	}
	if body := w.Body.String(); body == "" {
		t.Fatal("health check should return a non-empty body")
	}
}
