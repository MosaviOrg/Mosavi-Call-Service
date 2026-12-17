package mediaprovider

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// Endpoint normalization: UUID segments (callId and so on) are replaced by :id, everything else is untouched.
func TestNormalizeEndpoint(t *testing.T) {
	for in, want := range map[string]string{
		"/api/v2/video/call/my_call/6f2c5b1e-0000-4000-8000-000000000001/participants": "/api/v2/video/call/my_call/:id/participants",
		"/api/v2/video/call/my_call/BBB8940E-1B97-402A-97D6-2708B7FECA41":              "/api/v2/video/call/my_call/:id",
		"/api/v2/users":                         "/api/v2/users",
		"/api/v2/video/call/my_call/not-a-uuid": "/api/v2/video/call/my_call/not-a-uuid",
	} {
		if got := NormalizeEndpoint(in); got != want {
			t.Errorf("NormalizeEndpoint(%q) = %q, want %q", in, got, want)
		}
	}
}

// The logging Transport only observes on the side: responses and errors pass through unchanged.
func TestLoggingTransportPassesThrough(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	defer srv.Close()
	c := &http.Client{Transport: LoggingTransport{Provider: "test"}}
	resp, err := c.Get(srv.URL + "/x?api_key=k")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	srv.Close()
	if _, err := c.Get(srv.URL + "/x"); err == nil {
		t.Fatal("transport error must propagate")
	}
}
