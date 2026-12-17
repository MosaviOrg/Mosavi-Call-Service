package stream

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	getstream "github.com/GetStream/getstream-go/v7"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// All details of the inbound webhook protocol are contained in this file: signature verification, event type mapping, call_cid parsing.
// The domain layer only sees mediaprovider.Fact.
//
// Registration on the Stream side (dashboard -> Video -> Webhooks, or the UpdateApp API):
//
//	URL : https://<host>/hooks/stream
//	events: call.session_participant_joined / call.session_participant_left / call.session_ended
//
// Only these three types are subscribed; Translate ignores every other type.
//
// Protocol notes:
//   - Signature X-Signature = hex(HMAC-SHA256(APISecret, raw body)); the body may be gzip-compressed;
//     there is **no timestamp**, so replay protection can only rely on deduplication by X-Webhook-Id.
//   - The retry budget is small (at most 5 attempts / 15s in total per event, immediate retries without backoff): a 503 cannot recover from a long outage,
//     so terminal states still depend on Snapshot reconciliation to converge (the service has three channels: webhook / hint / scan).

// WebhookTranslator implements mediaprovider.WebhookTranslator.
type WebhookTranslator struct {
	secret   string
	callType string
	now      func() time.Time
}

// NewWebhookTranslator is wired by fxwire; secret is Config.APISecret.
func NewWebhookTranslator(cfg Config) *WebhookTranslator {
	return &WebhookTranslator{secret: cfg.APISecret, callType: cfg.CallType, now: time.Now}
}

func (w *WebhookTranslator) Provider() string { return mediaprovider.ProviderStream }

func rejected(format string, args ...any) error {
	return fmt.Errorf("stream webhook: %w: %s", mediaprovider.ErrWebhookRejected, fmt.Sprintf(format, args...))
}

// Translate verifies the signature and translates. Signature / payload errors are always ErrWebhookRejected (redelivery would not help).
func (w *WebhookTranslator) Translate(_ *apicontext.ApiContext, header http.Header, rawBody []byte) (*mediaprovider.Fact, bool, error) {
	sig := header.Get("X-Signature")
	if sig == "" {
		return nil, false, rejected("missing X-Signature")
	}
	// The signature covers the decompressed body, so the body has to be decompressed before it can be verified. Decompression is done here
	// with a limit on the decompressed size (the SDK's GunzipPayload has none, so a small unverified body could make the service allocate
	// hundreds of MiB). Verification uses the SDK, while parsing does **not** use the SDK event types:
	// the SDK Timestamp accepts only integer nanoseconds, while the time format of a webhook payload is decided by the Stream server
	// (the documented sample is an RFC3339 string); parsing with the SDK would silently reject every webhook as soon as the format differs.
	payload, err := gunzipLimited(rawBody, maxPayloadBytes)
	if err != nil {
		return nil, false, rejected("%v", err)
	}
	if !getstream.VerifySignature(payload, sig, w.secret) {
		return nil, false, rejected("signature mismatch")
	}
	var ev event
	if err := json.Unmarshal(payload, &ev); err != nil {
		return nil, false, rejected("decode: %v", err)
	}

	var kind mediaprovider.FactKind
	switch ev.Type {
	case getstream.EventTypeCallSessionParticipantJoined:
		kind = mediaprovider.FactParticipantJoined
	case getstream.EventTypeCallSessionParticipantLeft:
		kind = mediaprovider.FactParticipantLeft
	case getstream.EventTypeCallSessionEnded:
		kind = mediaprovider.FactSessionEnded
	default:
		return nil, false, nil // unsubscribed event type, ignored
	}
	user, session := ev.Participant.User.ID, ev.Participant.UserSessionID

	callType, callID, ok := strings.Cut(ev.CallCID, ":")
	if !ok || callID == "" {
		return nil, false, rejected("bad call_cid %q", ev.CallCID)
	}
	if callType != w.callType {
		// Another call type under the same Stream application (not created by this service); irrelevant to us.
		return nil, false, nil
	}
	// The deduplication key must be stable across redeliveries: X-Webhook-Id does not change between retries (official behaviour); if it is missing, exactly-once effect is impossible.
	eventID := header.Get("X-Webhook-Id")
	if eventID == "" {
		return nil, false, rejected("missing X-Webhook-Id")
	}

	// The fact time is the event created_at (when the event was generated), not participant.joined_at:
	// the latter is a connection-level time that may be earlier than this join (stale when a connection is reused) and is not suitable as the fact time.
	occurred := w.now()
	if !ev.CreatedAt.IsZero() {
		occurred = time.Time(ev.CreatedAt)
	}
	return &mediaprovider.Fact{
		Kind:            kind,
		Room:            mediaprovider.RoomRef{Name: callID, URL: "stream://" + callType + "/" + callID},
		UserID:          user,
		Session:         mediaprovider.SessionID(session),
		OccurredAt:      occurred,
		ProviderEventID: eventID,
		Reason:          ev.Reason,
	}, true, nil
}

// maxPayloadBytes is the limit on the decompressed payload. It equals the limit the controller puts on the raw body (1 MiB):
// an uncompressed delivery can never be larger than that, and a compressed one is held to the same limit after decompression.
const maxPayloadBytes = 1 << 20

var gzipMagic = []byte{0x1f, 0x8b}

// gunzipLimited detects gzip the same way as getstream.GunzipPayload (by the first two bytes, otherwise the body is returned as is),
// but fails once the decompressed data exceeds limit bytes. It reads at most limit+1 bytes, so memory use does not grow with the
// compression ratio.
func gunzipLimited(body []byte, limit int64) ([]byte, error) {
	if len(body) < 2 || !bytes.Equal(body[:2], gzipMagic) {
		return body, nil
	}
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("gzip decompression failed: %v", err)
	}
	defer zr.Close()
	out, err := io.ReadAll(io.LimitReader(zr, limit+1))
	if err != nil {
		return nil, fmt.Errorf("gzip decompression failed: %v", err)
	}
	if int64(len(out)) > limit {
		return nil, fmt.Errorf("decompressed payload exceeds %d bytes", limit)
	}
	return out, nil
}

// event is the field subset shared by the three session event types (field names match CallSession*Event of the SDK).
type event struct {
	Type      string   `json:"type"`
	CallCID   string   `json:"call_cid"`
	CreatedAt flexTime `json:"created_at"`
	// Reason is carried only by participant_left: the reason the participant left (for investigating "who made them leave"; goes to logs only).
	Reason      string `json:"reason"`
	Participant struct {
		UserSessionID string `json:"user_session_id"`
		User          struct {
			ID string `json:"id"`
		} `json:"user"`
	} `json:"participant"`
}

// flexTime accepts two time representations: an RFC3339 string (documented sample) and an integer Unix time (nanoseconds in the SDK REST format;
// nanoseconds / milliseconds / seconds are told apart by digit count). A parse failure is treated as the zero value and the caller falls back to the receipt time: a broken time field
// must not cause the whole fact to be rejected.
type flexTime time.Time

func (t *flexTime) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err == nil {
			if v, err := time.Parse(time.RFC3339Nano, s); err == nil {
				*t = flexTime(v)
			}
		}
		return nil
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return nil
	}
	switch {
	case n > 1e17: // nanoseconds
		*t = flexTime(time.Unix(0, n))
	case n > 1e11: // milliseconds
		*t = flexTime(time.UnixMilli(n))
	default:
		*t = flexTime(time.Unix(n, 0))
	}
	return nil
}

func (t flexTime) IsZero() bool { return time.Time(t).IsZero() }

var _ mediaprovider.WebhookTranslator = (*WebhookTranslator)(nil)
