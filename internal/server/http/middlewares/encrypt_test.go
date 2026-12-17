package middlewares

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	commonEncrypt "github.com/MosaviOrg/Mosavi-Go-Common/encrypt"
	"github.com/nbd-wtf/go-nostr"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
)

// A fixed pair of secp256k1 keys: one for the client and one for the server, and the NIP-44 shared key is negotiated from the two.
// The values are arbitrary but must be valid 32-byte hex.
const (
	testServerPriv = "b715f779a29e92d2d61f13e8542345f68a89f9618a7edc450f0d10410ef2b5a0"
	testClientPriv = "fb7b67092022ab4482215cda6839791262bad2227916a1d829518b569660ab28"
)

func init() { gin.SetMode(gin.TestMode) }

// pubOf derives the x-only public key from a private key.
//
// The NIP-44 shared key is symmetric: shared(clientPub, serverPriv) == shared(serverPub, clientPriv).
// So the "client" in the test encrypts with (serverPub, clientPriv) and the middleware decrypts with (clientPub, serverPriv),
// and both sides compute the same key, which is exactly the relation between a real client and the server.
func pubOf(t *testing.T, priv string) string {
	t.Helper()
	pub, err := nostr.GetPublicKey(priv)
	if err != nil {
		t.Fatalf("derive pubkey: %v", err)
	}
	return pub
}

func clientPubkey(t *testing.T) string { return pubOf(t, testClientPriv) }
func serverPubkey(t *testing.T) string { return pubOf(t, testServerPriv) }

// newEngine builds a minimal engine: Encrypt first, with a handler that echoes the request body.
func newEngine(serverPriv string) *gin.Engine {
	r := gin.New()
	g := r.Group("/api/v1", Encrypt(serverPriv))
	g.POST("/echo", func(c *gin.Context) {
		var body map[string]any
		_ = c.ShouldBindJSON(&body)
		c.JSON(http.StatusOK, gin.H{"code": 0, "msg": "ok", "data": body})
	})
	g.GET("/ping", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"code": 0, "msg": "ok", "data": gin.H{"pong": true}})
	})
	return r
}

// Encryption round trip: the request ciphertext gets in, the response ciphertext comes out, and decrypting it gives back the plaintext.
//
// This is the only assertion that really matters for the whole middleware: wrong encryption / decryption neither crashes nor reports an error,
// it just makes the client receive something that cannot be decrypted while the server logs stay silent.
func TestEncryptRoundTrip(t *testing.T) {
	pub := clientPubkey(t)
	r := newEngine(testServerPriv)

	plain := []byte(`{"conversationId":"abc","chatType":1,"isVideo":true}`)
	wire, err := commonEncrypt.HybridEncryptAES(plain, serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatalf("client encrypt: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/echo", strings.NewReader(wire.Body.CT))
	req.Header.Set(HeaderContentEK, wire.Header.EK)
	req.Header.Set("Pubkey", pub)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status: %d", w.Code)
	}
	respEK := w.Header().Get(HeaderContentEK)
	if respEK == "" {
		t.Fatal("the response must carry x-content-ek, otherwise the client has no way to decrypt it")
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("the Content-Type of an encrypted response should be text/plain, got %q", ct)
	}

	got, err := commonEncrypt.HybridDecryptAES(respEK, w.Body.String(), serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatalf("client decrypt response: %v", err)
	}
	var envelope struct {
		Code int            `json:"code"`
		Msg  string         `json:"msg"`
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(got, &envelope); err != nil {
		t.Fatalf("the decrypted content should be the business envelope JSON: %v (%s)", err, got)
	}
	if envelope.Code != 0 || envelope.Data["conversationId"] != "abc" {
		t.Fatalf("content does not match after the round trip: %+v", envelope)
	}
	// chatType is a number and comes back from JSON as float64; this also pins that the request body was really decrypted before reaching the handler.
	if envelope.Data["chatType"] != float64(1) {
		t.Fatalf("the request body was not decrypted correctly: %+v", envelope.Data)
	}
}

// A GET has no request body, so only the response is encrypted.
func TestEncryptGetOnlyEncryptsResponse(t *testing.T) {
	pub := clientPubkey(t)
	r := newEngine(testServerPriv)

	// A GET must also carry ek: it is the client's declaration "I want encryption" and is independent of whether there is a request body.
	wire, err := commonEncrypt.HybridEncryptAES([]byte("{}"), serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/ping", nil)
	req.Header.Set(HeaderContentEK, wire.Header.EK)
	req.Header.Set("Pubkey", pub)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	respEK := w.Header().Get(HeaderContentEK)
	if respEK == "" {
		t.Fatal("the response of a GET must be encrypted as well")
	}
	got, err := commonEncrypt.HybridDecryptAES(respEK, w.Body.String(), serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Contains(got, []byte(`"pong":true`)) {
		t.Fatalf("response content: %s", got)
	}
}

// Empty-body POST + ek -> must succeed, with an encrypted response.
//
// Endpoints such as /accept /end have no request body in the contract, so an encrypted client has nothing to encrypt when calling them
// and only sends the ek header to declare "please encrypt the response". Treating them as "a POST must be decrypted" would wrongly reject them (6409)
// and keep encrypted clients from using these endpoints.
func TestEmptyBodyPostSkipsRequestDecryption(t *testing.T) {
	pub := clientPubkey(t)
	r := newEngine(testServerPriv)

	wire, err := commonEncrypt.HybridEncryptAES([]byte("{}"), serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/echo", nil) // empty body
	req.Header.Set(HeaderContentEK, wire.Header.EK)
	req.Header.Set("Pubkey", pub)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("an encrypted request with an empty body should be accepted: %d %s", w.Code, w.Body.String())
	}
	respEK := w.Header().Get(HeaderContentEK)
	if respEK == "" {
		t.Fatal("the response to an empty-body request must be encrypted as well")
	}
	got, err := commonEncrypt.HybridDecryptAES(respEK, w.Body.String(), serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	var envelope struct {
		Code int `json:"code"`
	}
	if err := json.Unmarshal(got, &envelope); err != nil {
		t.Fatalf("the decrypted content should be a business envelope: %v (%s)", err, got)
	}
	if envelope.Code != 0 {
		t.Fatalf("business handling should complete normally, got code=%d", envelope.Code)
	}
}

// Plaintext clients without ek are unaffected: both kinds of client coexist on the same endpoint, which is the point of "decided per request".
func TestPlaintextPassesThrough(t *testing.T) {
	r := newEngine(testServerPriv)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/echo",
		strings.NewReader(`{"conversationId":"abc"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Pubkey", clientPubkey(t))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Header().Get(HeaderContentEK) != "" {
		t.Fatal("the response to a plaintext request must not carry ek")
	}
	if !strings.Contains(w.Body.String(), `"conversationId":"abc"`) {
		t.Fatalf("plaintext should be handled as is: %s", w.Body.String())
	}
}

// Corrupted ciphertext / mismatched key -> 6409, and the request **must not** be let through as plaintext.
// Letting it through is the truly dangerous failure mode: ShouldBind would fail to parse the ciphertext and it would turn into a
// "parameter error", completely hiding the real cause (a misconfigured key).
func TestBadCiphertextRejected(t *testing.T) {
	pub := clientPubkey(t)
	r := newEngine(testServerPriv)

	wire, err := commonEncrypt.HybridEncryptAES([]byte(`{"a":1}`), serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/echo",
		strings.NewReader(wire.Body.CT+"tampered"))
	req.Header.Set(HeaderContentEK, wire.Header.EK)
	req.Header.Set("Pubkey", pub)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assertCode(t, w, xerror.CodeDecryptRequestFailed)
}

// When no server private key is configured, a request carrying ek must be rejected instead of silently treated as plaintext.
func TestNoServerKeyRejectsEncrypted(t *testing.T) {
	pub := clientPubkey(t)
	r := newEngine("") // not configured

	wire, err := commonEncrypt.HybridEncryptAES([]byte(`{"a":1}`), serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/echo", strings.NewReader(wire.Body.CT))
	req.Header.Set(HeaderContentEK, wire.Header.EK)
	req.Header.Set("Pubkey", pub)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assertCode(t, w, xerror.CodeDecryptRequestFailed)
}

// A missing / malformed Pubkey makes encryption impossible, so it is rejected directly: even if it were let through, the response could not be encrypted.
func TestMissingPubkeyRejected(t *testing.T) {
	r := newEngine(testServerPriv)

	wire, err := commonEncrypt.HybridEncryptAES([]byte(`{"a":1}`), serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/echo", strings.NewReader(wire.Body.CT))
	req.Header.Set(HeaderContentEK, wire.Header.EK) // deliberately no Pubkey
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assertCode(t, w, xerror.CodeDecryptRequestFailed)
}

func assertCode(t *testing.T, w *httptest.ResponseRecorder, want xerror.Code) {
	t.Helper()
	if w.Code != http.StatusOK {
		t.Fatalf("the HTTP status is always 200, got %d", w.Code)
	}
	var envelope struct {
		Code int `json:"code"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("a failure response should be a plaintext envelope (the client cannot decrypt at this point): %v (%s)", err, w.Body.String())
	}
	if envelope.Code != int(want) {
		t.Fatalf("want code %d, got %d (%s)", want, envelope.Code, w.Body.String())
	}
}

// When the response cannot be encrypted (here: a well-formed Pubkey header that is not a curve point), the handler's body
// is never sent in plaintext: the client gets a plaintext error envelope without data instead.
func TestResponseEncryptionFailureWithholdsBody(t *testing.T) {
	r := newEngine(testServerPriv)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/ping", nil)
	req.Header.Set(HeaderContentEK, "declares-encryption")
	req.Header.Set("Pubkey", strings.Repeat("f", 64))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Header().Get(HeaderContentEK) != "" {
		t.Fatal("no encrypted response can exist when encryption failed")
	}
	if strings.Contains(w.Body.String(), "pong") {
		t.Fatalf("the handler's response leaked in plaintext: %s", w.Body.String())
	}
	assertCode(t, w, xerror.CodeInternalError)
}

// countingReader is an endless body that records how many bytes the server pulled from it.
type countingReader struct{ n int64 }

func (r *countingReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'A'
	}
	r.n += int64(len(p))
	return len(p), nil
}

// An encrypted body above MaxEncryptedBodyBytes is refused with 8400 and never read in full, whether or not the
// request declares its length.
func TestOversizedEncryptedBodyRejectedBeforeReading(t *testing.T) {
	pub := clientPubkey(t)
	r := newEngine(testServerPriv)

	t.Run("streamed body without a length", func(t *testing.T) {
		body := &countingReader{}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/echo", body)
		req.ContentLength = -1
		req.Header.Set(HeaderContentEK, "declares-encryption")
		req.Header.Set("Pubkey", pub)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		assertCode(t, w, xerror.CodeInvalidParam)
		if body.n > MaxEncryptedBodyBytes+64<<10 {
			t.Fatalf("read %d bytes, the limit is %d", body.n, MaxEncryptedBodyBytes)
		}
	})

	t.Run("declared length above the limit", func(t *testing.T) {
		body := &countingReader{}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/echo", body)
		req.ContentLength = MaxEncryptedBodyBytes + 1
		req.Header.Set(HeaderContentEK, "declares-encryption")
		req.Header.Set("Pubkey", pub)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		assertCode(t, w, xerror.CodeInvalidParam)
		if body.n != 0 {
			t.Fatalf("read %d bytes of a body that declared itself too large", body.n)
		}
	})
}

// The largest plaintext a controller accepts (1 MiB, readBody) still fits once encrypted.
func TestLargestAcceptedPlaintextFitsEncrypted(t *testing.T) {
	pub := clientPubkey(t)
	r := newEngine(testServerPriv)

	plain := []byte(`{"pad":"` + strings.Repeat("x", 1<<20-10) + `"}`)
	wire, err := commonEncrypt.HybridEncryptAES(plain, serverPubkey(t), testClientPriv)
	if err != nil {
		t.Fatal(err)
	}
	if len(wire.Body.CT) > MaxEncryptedBodyBytes {
		t.Fatalf("ciphertext of %d plaintext bytes is %d bytes, above the %d limit", len(plain), len(wire.Body.CT), MaxEncryptedBodyBytes)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/echo", strings.NewReader(wire.Body.CT))
	req.Header.Set(HeaderContentEK, wire.Header.EK)
	req.Header.Set("Pubkey", pub)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK || w.Header().Get(HeaderContentEK) == "" {
		t.Fatalf("status %d, ek %q: the request was not accepted (%.200s)", w.Code, w.Header().Get(HeaderContentEK), w.Body.String())
	}
}
