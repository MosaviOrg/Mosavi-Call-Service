package controller

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

type fakeTranslator struct {
	name     string
	err      error
	relevant bool
}

func (f fakeTranslator) Provider() string { return f.name }

func (f fakeTranslator) Translate(*apicontext.ApiContext, http.Header, []byte) (*mediaprovider.Fact, bool, error) {
	return nil, f.relevant, f.err
}

// The entry path follows the provider name of the translator; without a translator no entry is opened.
func TestMediaWebhookRoutesFollowProvider(t *testing.T) {
	gin.SetMode(gin.TestMode)
	routes := func(tr mediaprovider.WebhookTranslator) []string {
		r := gin.New()
		RegisterMediaWebhook(MediaWebhook{Route: r.Group(""), Translator: tr})
		var out []string
		for _, ri := range r.Routes() {
			out = append(out, ri.Method+" "+ri.Path)
		}
		return out
	}
	if got := routes(nil); len(got) != 0 {
		t.Fatalf("no translator routes = %v", got)
	}
	if got := routes(fakeTranslator{name: "stream"}); len(got) != 1 || got[0] != "POST /hooks/stream" {
		t.Fatalf("stream deployment routes = %v", got)
	}
}

// The 200 / 503 convention: permanently unprocessable (signature failure) and irrelevant events return 200, temporary failures return 503 to request redelivery.
func TestMediaWebhookStatusCodes(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name string
		tr   fakeTranslator
		want int
	}{
		{"rejected", fakeTranslator{name: "stream", err: fmt.Errorf("x: %w", mediaprovider.ErrWebhookRejected)}, http.StatusOK},
		{"transient", fakeTranslator{name: "stream", err: fmt.Errorf("public key unavailable")}, http.StatusServiceUnavailable},
		{"irrelevant", fakeTranslator{name: "stream"}, http.StatusOK},
	}
	for _, c := range cases {
		r := gin.New()
		RegisterMediaWebhook(MediaWebhook{Route: r.Group(""), Translator: c.tr})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/hooks/stream", strings.NewReader(`{}`)))
		if w.Code != c.want {
			t.Errorf("%s: status = %d, want %d", c.name, w.Code, c.want)
		}
	}
}
