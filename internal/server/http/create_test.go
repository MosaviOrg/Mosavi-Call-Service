package http

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	commonEncrypt "github.com/MosaviOrg/Mosavi-Go-Common/encrypt"
	"github.com/nbd-wtf/go-nostr"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server/http/middlewares"
)

const (
	testServerPriv = "b715f779a29e92d2d61f13e8542345f68a89f9618a7edc450f0d10410ef2b5a0"
	testClientPriv = "fb7b67092022ab4482215cda6839791262bad2227916a1d829518b569660ab28"
)

// bigJSON must be large enough for the gzip middleware to compress it (it does not compress very small responses).
var bigJSON = `{"code":0,"msg":"ok","data":"` + strings.Repeat("A", 2048) + `"}`

func pubOf(t *testing.T, priv string) string {
	t.Helper()
	pub, err := nostr.GetPublicKey(priv)
	if err != nil {
		t.Fatalf("derive pubkey: %v", err)
	}
	return pub
}

// engineWithEcho is assembled with the real Create(), and then a route behind the encryption middleware is attached:
// the middleware order is exactly what this test watches, so it must not build its own gin.New() setup.
func engineWithEcho(t *testing.T) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := Create(config.Env{})
	g := r.Group("/api/v1", middlewares.Encrypt(testServerPriv))
	g.GET("/big", func(c *gin.Context) {
		c.Data(http.StatusOK, "application/json", []byte(bigJSON))
	})
	return r
}

// Plaintext + Accept-Encoding: gzip -> compressed normally (proves the Gzip middleware is really attached).
func TestPlaintextIsGzipped(t *testing.T) {
	r := engineWithEcho(t)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/big", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("a plaintext response should be gzip-compressed, got Content-Encoding=%q", w.Header().Get("Content-Encoding"))
	}
	zr, err := gzip.NewReader(w.Body)
	if err != nil {
		t.Fatalf("the response is not a valid gzip stream: %v", err)
	}
	got, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("decompression failed: %v", err)
	}
	if string(got) != bigJSON {
		t.Fatal("the decompressed content differs from the original")
	}
}

// Encrypted + Accept-Encoding: gzip -> **must not be compressed**.
//
// This is the only reason SkipGzipForEncrypt exists, and the nastiest failure mode of the whole chain:
// with the wrong order Gzip compresses first and Encrypt then encrypts the compressed stream as plaintext, neither middleware reports an error,
// the logs stay silent, and the client decrypts a blob of gzip bytes and tries to parse it as JSON.
func TestEncryptedIsNotGzipped(t *testing.T) {
	r := engineWithEcho(t)
	clientPub, serverPub := pubOf(t, testClientPriv), pubOf(t, testServerPriv)

	wire, err := commonEncrypt.HybridEncryptAES([]byte("{}"), serverPub, testClientPriv)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/big", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	req.Header.Set(middlewares.HeaderContentEK, wire.Header.EK)
	req.Header.Set("Pubkey", clientPub)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if enc := w.Header().Get("Content-Encoding"); enc != "" {
		t.Fatalf("an encrypted response must not carry Content-Encoding, got %q: SkipGzipForEncrypt is not effective or the order is wrong", enc)
	}

	respEK := w.Header().Get(middlewares.HeaderContentEK)
	if respEK == "" {
		t.Fatal("an encrypted response must carry x-content-ek")
	}
	got, err := commonEncrypt.HybridDecryptAES(respEK, w.Body.String(), serverPub, testClientPriv)
	if err != nil {
		t.Fatalf("decryption failed (this must fail if the response was compressed): %v", err)
	}
	// The decrypted result must be the original JSON, not gzip bytes.
	if string(got) != bigJSON {
		t.Fatalf("the decrypted content should be the original plaintext JSON, first 16 bytes were: %q", got[:min(16, len(got))])
	}
}

// /health writes no access log (the load balancer probes it every few seconds), but it must still respond as usual.
// Only the behaviour is checked here; the absence of the log is guaranteed by the RequestLogger implementation.
func TestHealthPathStillServed(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := Create(config.Env{})
	r.GET("/health", func(c *gin.Context) { c.String(http.StatusOK, "ok") })

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK || w.Body.String() != "ok" {
		t.Fatalf("health: %d %q", w.Code, w.Body.String())
	}
}

// CORS preflight must allow all custom headers of the contract and expose x-content-ek:
// if one is missing, a web client is either blocked at preflight or cannot get the ek and cannot decrypt encrypted responses.
func TestCORSAllowsContractHeaders(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := Create(config.Env{})
	r.POST("/api/v1/calls", func(c *gin.Context) { c.Status(http.StatusOK) })

	req := httptest.NewRequest(http.MethodOptions, "/api/v1/calls", nil)
	req.Header.Set("Origin", "https://app.example.com")
	req.Header.Set("Access-Control-Request-Method", "POST")
	req.Header.Set("Access-Control-Request-Headers",
		"Trace-Id,Root-Trace-Id,Pubkey,Timestamp,Sign,Device-Id,"+middlewares.HeaderContentEK)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	allow := strings.ToLower(w.Header().Get("Access-Control-Allow-Headers"))
	for _, h := range []string{"trace-id", "root-trace-id", "pubkey", "timestamp", "sign", "device-id", middlewares.HeaderContentEK} {
		if !strings.Contains(allow, h) {
			t.Fatalf("preflight did not allow %s: %q", h, allow)
		}
	}
	// Expose-Headers is sent on the **actual response** rather than the preflight response, so a real request is sent to check it.
	// Without it browser JS cannot read x-content-ek and encrypted responses cannot be decrypted.
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/calls", nil)
	req2.Header.Set("Origin", "https://app.example.com")
	w2 := httptest.NewRecorder()
	r.ServeHTTP(w2, req2)

	expose := strings.ToLower(w2.Header().Get("Access-Control-Expose-Headers"))
	if !strings.Contains(expose, middlewares.HeaderContentEK) {
		t.Fatalf("%s must be exposed, otherwise the browser cannot read it: %q", middlewares.HeaderContentEK, expose)
	}
}
