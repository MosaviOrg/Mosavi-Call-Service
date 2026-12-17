package stream

import (
	"bytes"
	"compress/gzip"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

func verifyHS256(parts []string, secret string) bool {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(parts[0] + "." + parts[1]))
	return hmac.Equal([]byte(base64.RawURLEncoding.EncodeToString(mac.Sum(nil))), []byte(parts[2]))
}

func sign(body []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func hdr(sig, id string) http.Header {
	h := http.Header{}
	if sig != "" {
		h.Set("X-Signature", sig)
	}
	if id != "" {
		h.Set("X-Webhook-Id", id)
	}
	return h
}

func translator() *WebhookTranslator {
	return NewWebhookTranslator(Config{APISecret: testSecret, CallType: testType})
}

// Payloads are built from the SDK event types (CallSessionParticipant*Event / CallSessionEndedEvent).
const joinedBody = `{"type":"call.session_participant_joined","call_cid":"` + testType + `:` + callID + `",
	"created_at":"2026-10-05T10:00:01Z","session_id":"s1",
	"participant":{"user":{"id":"` + userA + `"},"user_session_id":"sess-a","role":"user","joined_at":"2026-10-05T09:58:00Z"}}`

func TestTranslateWebhook(t *testing.T) {
	cases := []struct {
		name string
		body string
		kind mediaprovider.FactKind
		user string
		sess string
		at   time.Time
		why  string
	}{
		{"joined", joinedBody, mediaprovider.FactParticipantJoined, userA, "sess-a", time.Date(2026, 10, 5, 10, 0, 1, 0, time.UTC), ""},
		{"left", `{"type":"call.session_participant_left","call_cid":"` + testType + `:` + callID + `","created_at":"2026-10-05T10:05:00Z",
			"session_id":"s1","duration_seconds":299,"reason":"sample reason","participant":{"user":{"id":"` + userB + `"},"user_session_id":"sess-b","role":"user","joined_at":"2026-10-05T10:00:00Z"}}`,
			mediaprovider.FactParticipantLeft, userB, "sess-b", time.Date(2026, 10, 5, 10, 5, 0, 0, time.UTC), "sample reason"},
		{"session ended", `{"type":"call.session_ended","call_cid":"` + testType + `:` + callID + `","created_at":"2026-10-05T10:06:00Z","session_id":"s1","call":{"id":"` + callID + `"}}`,
			mediaprovider.FactSessionEnded, "", "", time.Date(2026, 10, 5, 10, 6, 0, 0, time.UTC), ""},
	}
	for _, c := range cases {
		f, relevant, err := translator().Translate(apicontext.New(), hdr(sign([]byte(c.body), testSecret), "wh-1"), []byte(c.body))
		if err != nil || !relevant {
			t.Fatalf("%s: relevant=%v err=%v", c.name, relevant, err)
		}
		if f.Kind != c.kind || f.Room.Name != callID || f.UserID != c.user || string(f.Session) != c.sess || f.ProviderEventID != "wh-1" || f.Reason != c.why {
			t.Fatalf("%s: fact = %+v", c.name, f)
		}
		// The fact time is the event created_at, not participant.joined_at (a connection-level time).
		if !f.OccurredAt.Equal(c.at) {
			t.Fatalf("%s: occurred = %v, want %v", c.name, f.OccurredAt, c.at)
		}
	}
}

// Both time formats are accepted: integer nanoseconds (SDK REST format) and an RFC3339 string (documented sample).
func TestTranslateWebhookIntegerTimestamp(t *testing.T) {
	body := `{"type":"call.session_participant_left","call_cid":"` + testType + `:` + callID + `","created_at":1791194700000000000,
		"session_id":"s1","participant":{"user":{"id":"` + userB + `"},"user_session_id":"sess-b"}}`
	f, relevant, err := translator().Translate(apicontext.New(), hdr(sign([]byte(body), testSecret), "wh-3"), []byte(body))
	if err != nil || !relevant {
		t.Fatalf("relevant=%v err=%v", relevant, err)
	}
	if want := time.Date(2026, 10, 5, 10, 5, 0, 0, time.UTC); !f.OccurredAt.Equal(want) {
		t.Fatalf("occurred = %v, want %v", f.OccurredAt, want)
	}
}

// Stream may deliver gzip-compressed bodies: the signature is computed over the decompressed body.
func TestTranslateWebhookGzip(t *testing.T) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write([]byte(joinedBody))
	_ = zw.Close()
	f, relevant, err := translator().Translate(apicontext.New(), hdr(sign([]byte(joinedBody), testSecret), "wh-2"), buf.Bytes())
	if err != nil || !relevant || f.UserID != userA {
		t.Fatalf("gzip body: fact=%+v relevant=%v err=%v", f, relevant, err)
	}
}

func gzipBytes(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// paddedJoinedBody prepends a padding field to joinedBody so that the JSON is exactly size bytes long.
func paddedJoinedBody(t *testing.T, size int) []byte {
	t.Helper()
	const head = `{"pad":"`
	const sep = `",`
	n := size - len(head) - len(sep) - (len(joinedBody) - 1)
	if n < 0 {
		t.Fatalf("size %d too small", size)
	}
	body := head + strings.Repeat("a", n) + sep + joinedBody[1:]
	if len(body) != size {
		t.Fatalf("padded body is %d bytes, want %d", len(body), size)
	}
	return []byte(body)
}

// The decompressed size is limited: a compressed payload of exactly the limit is processed as usual,
// one byte more is rejected (even with a valid signature).
func TestTranslateWebhookGzipPayloadLimit(t *testing.T) {
	atLimit := paddedJoinedBody(t, maxPayloadBytes)
	f, relevant, err := translator().Translate(apicontext.New(), hdr(sign(atLimit, testSecret), "wh-limit-1"), gzipBytes(t, atLimit))
	if err != nil || !relevant || f.UserID != userA {
		t.Fatalf("payload at limit: fact=%+v relevant=%v err=%v", f, relevant, err)
	}

	overLimit := paddedJoinedBody(t, maxPayloadBytes+1)
	_, _, err = translator().Translate(apicontext.New(), hdr(sign(overLimit, testSecret), "wh-limit-2"), gzipBytes(t, overLimit))
	if !errors.Is(err, mediaprovider.ErrWebhookRejected) || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("payload over limit: want ErrWebhookRejected (exceeds), got %v", err)
	}
}

// Decompression runs before signature verification, so an unverified body with a high compression ratio must not make
// the service allocate memory in proportion to its decompressed size. 64 MiB of zeros compress to about 64 KiB;
// without the limit this call allocates well over 64 MiB.
func TestTranslateWebhookGzipBombBoundedMemory(t *testing.T) {
	bomb := gzipBytes(t, make([]byte, 64<<20))
	h := hdr(sign([]byte(joinedBody), testSecret), "wh-limit-3")
	tr := translator()

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _, err := tr.Translate(apicontext.New(), h, bomb)
	runtime.ReadMemStats(&after)

	if !errors.Is(err, mediaprovider.ErrWebhookRejected) {
		t.Fatalf("want ErrWebhookRejected, got %v", err)
	}
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 16<<20 {
		t.Fatalf("Translate allocated %d bytes for a %d-byte body, want <= 16 MiB", alloc, len(bomb))
	}
}

func TestTranslateWebhookRejects(t *testing.T) {
	body := []byte(joinedBody)
	for name, h := range map[string]http.Header{
		"no signature":   hdr("", "wh-1"),
		"bad signature":  hdr(sign(body, "wrong-secret"), "wh-1"),
		"no webhook id ": hdr(sign(body, testSecret), ""),
	} {
		_, _, err := translator().Translate(apicontext.New(), h, body)
		if !errors.Is(err, mediaprovider.ErrWebhookRejected) {
			t.Errorf("%s: want ErrWebhookRejected, got %v", name, err)
		}
	}
}

// Unsubscribed types and other call types: irrelevant to us, answered with 200 without entering a transaction.
func TestTranslateWebhookIgnores(t *testing.T) {
	for name, body := range map[string]string{
		"other event":     `{"type":"call.created","call_cid":"` + testType + `:` + callID + `","created_at":"2026-10-05T10:00:00Z","call":{"id":"x"},"members":[]}`,
		"other call type": `{"type":"call.session_ended","call_cid":"livestream:` + callID + `","created_at":"2026-10-05T10:06:00Z","session_id":"s1","call":{"id":"x"}}`,
	} {
		f, relevant, err := translator().Translate(apicontext.New(), hdr(sign([]byte(body), testSecret), "wh-9"), []byte(body))
		if err != nil || relevant || f != nil {
			t.Errorf("%s: want ignored, got fact=%+v relevant=%v err=%v", name, f, relevant, err)
		}
	}
}
