package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip44"
	"github.com/nbd-wtf/go-nostr/nip59"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// Call record trace (Relay-001/002 of the push-events document). The content / tags follow the existing format,
// and renaming any field here would make the call entries on the chat page disappear.
//
// 1v1 and group have different delivery forms:
// 1v1 is a plaintext event delivered directly to the relay; the group record is an ordinary group message and goes through an NIP-59 gift wrap:
// rumor(3042) -> seal(13) -> gift wrap(1059), and the relay sees only the ciphertext and p=the group gen pubkey.

const (
	// 1v1 call record kinds. 104 and 1404 are not encryption variants but "whether burn-after-reading is on":
	// the latter additionally carries the three tags l / expiration / ttl, and its content is likewise plaintext.
	nostrKindDM          = 104
	nostrKindDMEphemeral = 1404

	// nostrKindGroupRumor is the kind of a group call record, with the value of the kind of a Moss group message (3042):
	// a group call record is in essence a group message sent by the server on behalf of someone. It is the innermost rumor of the gift wrap and
	// **never goes online on its own**: what is sent to the relay is the kind 1059 wrap, and burn-after-reading is also attached to the wrap,
	// so there is no "group burn-after-reading kind" corresponding to 1405.
	nostrKindGroupRumor = 3042

	// nostrServerTagVersion is the version tag attached to a message sent by the server on behalf of someone = the minimum client version that can see this message.
	// When the local client version is lower than it, "please upgrade to the latest version to view this" is displayed,
	// used to prompt users of low versions to upgrade for new-feature messages. It is set to 1.0.0, the lowest client version, so that every client can see it
	// (a higher hard-coded value would make some clients judge group call records as requiring an upgrade).
	nostrServerTagVersion = "1.0.0"

	// msg_type is the tag with which the client tells message types apart (existing format, do not change).
	nostrMsgTypeDM    = "7"
	nostrMsgTypeGroup = "12"

	// nostrRelayUserAgent identifies this service in the relay handshake (space-separated Key/Value, the same layout as
	// the app User-Agent). The relay only logs it.
	nostrRelayUserAgent = "OS/server AppName/Mosavi-Call-Service"

	nostrDefaultConnTimeout    = 30 * time.Second
	nostrDefaultPublishTimeout = 10 * time.Second

	// nostrEphemeralGrace: the extra grace that expiration keeps over ttl, for offline devices to pull later.
	// The existing value is 30 days, and the client counts down by itself from the ttl tag: making it smaller would stop offline users from seeing the record.
	nostrEphemeralGrace = 30 * 24 * time.Hour
)

// Call record states (the values of chat_call_state in the existing format).
const (
	nostrStateCreated  = "created"
	nostrStateDeclined = "declined"
	nostrStateCanceled = "canceled"
	nostrStateTimeout  = "timeout"
	nostrStateEnded    = "ended"
	// nostrStateBusy corresponds to "busy, unanswered" / "the other party is busy" (the busy message).
	// It must not be merged into timeout: that is "nobody answered", and its text is not the same as busy.
	nostrStateBusy = "busy"
)

// dmExtra / groupExtra are the JSON in the extra tag (existing structure, do not rename fields).
type dmExtra struct {
	ChatCallState string `json:"chat_call_state"`
	ChatCallType  string `json:"chat_call_type"`
	Duration      int64  `json:"duration"` // milliseconds (⚠️ the field of the same name in the legacy system is in seconds)
	Caller        string `json:"caller"`
	Callee        string `json:"callee"`
}

type groupExtra struct {
	ChatCallState string   `json:"chat_call_state"`
	ChatCallType  string   `json:"chat_call_type"`
	Caller        string   `json:"caller"`
	Joined        []string `json:"joined"` // members who have been in the room; those not in it are rendered as "did not join this group call"
}

// NostrServer implements NostrPublisher: it is called by the Nostr publish task worker after the terminal state,
// and on failure it returns an error so that the worker retries with exponential backoff.
type NostrServer struct {
	config config.Env
	// ephemeral provides the burn-after-reading configuration; nil means not enabled (everything is published as ordinary events).
	ephemeral EphemeralConfigSource
	// groupKeys provides the group gen pubkey; when nil the p tag of the group record is left empty (as before, only logged and not blocking).
	groupKeys GroupKeySource
}

// EphemeralConfigSource queries the burn-after-reading configuration of the conversation a call belongs to (provided by the MOSS API).
// A returned ttlSecs<=0 means it is not enabled.
//
// This interface no longer returns chatId: the i tag of a 1v1 call is always present and its value is sha256 (the two pubkeys sorted and concatenated),
// computed locally by this service (dmChatID); the conversation identifier of a group is the groupId, which is already in the id tag.
type EphemeralConfigSource interface {
	CallEphemeralConfig(ctx *apicontext.ApiContext, c *call.Call) (ttlSecs int64, err error)
}

// GroupKeySource provides the gen pubkey of a group: the p tag of a group call record takes it, and the client uses it to locate the conversation.
// It is provided by the gen-pubkey endpoint of the MOSS API.
type GroupKeySource interface {
	GroupGenPubkey(ctx *apicontext.ApiContext, groupID string) (string, error)
}

func NewNostrServer(cfg config.Env) *NostrServer {
	return &NostrServer{config: cfg}
}

// NewNostrPublisher binds to the NostrPublisher port (for fx wiring).
func NewNostrPublisher(s *NostrServer) NostrPublisher { return s }

// SetEphemeralSource connects the burn-after-reading configuration source (when not connected, records are published as ordinary events).
func (n *NostrServer) SetEphemeralSource(src EphemeralConfigSource) { n.ephemeral = src }

// SetGroupKeySource connects the group gen pubkey query source.
func (n *NostrServer) SetGroupKeySource(src GroupKeySource) { n.groupKeys = src }

// groupGenPubkey takes the group gen pubkey; if it cannot be obtained it only warns and does not block, because the record must still leave a trace
// (consistent with the existing behaviour, which likewise sends an event with an empty p when it cannot be obtained).
func (n *NostrServer) groupGenPubkey(ctx *apicontext.ApiContext, groupID string) string {
	if n.groupKeys == nil {
		return ""
	}
	pk, err := n.groupKeys.GroupGenPubkey(ctx, groupID)
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			Warnf("[Nostr] group gen pubkey lookup failed, publishing with empty p tag groupId=%s: %s", groupID, log.SafeErr(err))
		return ""
	}
	return pk
}

func (n *NostrServer) enabled() bool {
	return strings.TrimSpace(n.config.Nostr.RequestPrikey) != "" && len(n.relays()) > 0
}

func (n *NostrServer) relays() []string {
	out := make([]string, 0, len(n.config.Nostr.Relays))
	for _, r := range n.config.Nostr.Relays {
		if r = strings.TrimSpace(r); r != "" {
			out = append(out, r)
		}
	}
	return out
}

// PublishCallRecord publishes one call record.
// The caller (the worker) already guarantees that only calls that entered the publish window are enqueued;
// talkMS is also computed by the worker and passed in (see the comment of the NostrPublisher port).
func (n *NostrServer) PublishCallRecord(ctx *apicontext.ApiContext, c *call.Call, kind call.RecordKind, talkMS int64, joined []string) error {
	if !n.enabled() {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", c.CallID)).
			Warnf("[Nostr] not configured, call record dropped type=%s reason=%s", c.CallType, c.EndReason)
		return nil
	}

	rec, err := n.buildEvent(ctx, c, kind, talkMS, joined)
	if err != nil {
		return err
	}
	if err := n.sendEvent(ctx, c.CallID, rec); err != nil {
		return err
	}
	// Publish trace: when a duration is disputed, "how much was computed and how much was sent" can be matched without querying the DB
	// (the logs must hold something to reconcile against when a client reports a wrong duration).
	log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
		WithFields(log.String("callId", c.CallID)).
		Infof("[Nostr] call record published type=%s record=%s reason=%s durationMs=%d kind=%d wrapped=%t",
			c.CallType, kind, c.EndReason, talkMS, rec.kind, rec.wrapTo != "")
	return nil
}

// nostrRecord is a call record waiting to be published. When wrapTo is non-empty it is encrypted as an NIP-59 gift wrap and delivered to that
// pubkey (a group record, whose recipient is the group gen pubkey); when empty it is delivered directly in plaintext (a 1v1 record).
type nostrRecord struct {
	content string
	tags    nostr.Tags
	kind    int
	ttlSecs int64
	wrapTo  string
}

// buildEvent assembles the event content; ttlSecs>0 means burn-after-reading (a 1v1 call switches the kind and adds the i tag,
// and for a group the gift wrap layer carries l/expiration/ttl).
func (n *NostrServer) buildEvent(ctx *apicontext.ApiContext, c *call.Call, kind call.RecordKind, talkMS int64, joined []string) (nostrRecord, error) {
	var state string
	switch kind {
	case call.RecordCreated:
		// created exists only for groups: one is sent on first activation, so that the group conversation page immediately shows "XX started a group call"
		// (existing behaviour; without it only one terminal record would be sent, and a group member who is offline / whose process was killed
		// would see no trace at all on the chat page before the whole call ended).
		if c.CallType != call.CallTypeGroup {
			return nostrRecord{}, fmt.Errorf("nostr: created record is group-only, got %s", c.CallType)
		}
		state = nostrStateCreated
	default:
		state = nostrCallState(c)
		if state == "" {
			// A terminal state outside the publish window must not be enqueued; reaching here means the worker and ReachedPublishWindow
			// disagree, and an error is returned so that the task backs off, retries and the problem is exposed.
			return nostrRecord{}, fmt.Errorf("nostr: end reason %q is not publishable", c.EndReason)
		}
	}

	ttlSecs := n.ephemeralFor(ctx, c)

	if c.CallType == call.CallTypeGroup {
		genPubkey := n.groupGenPubkey(ctx, c.GroupID)
		if genPubkey == "" {
			// In the era of plaintext events an empty p was sent anyway, but not with gift wraps: the whole wrap is encrypted to the gen pubkey,
			// and without it not even the ciphertext can be produced. An error is returned so that the worker backs off and retries.
			return nostrRecord{}, fmt.Errorf("nostr: group gen pubkey unavailable groupId=%s", c.GroupID)
		}
		content, tags := groupCallContentAndTags(state, c, genPubkey, joined)
		return nostrRecord{content: content, tags: tags, kind: nostrKindGroupRumor,
			ttlSecs: ttlSecs, wrapTo: genPubkey}, nil
	}

	evKind := nostrKindDM
	if ttlSecs > 0 {
		evKind = nostrKindDMEphemeral
	}
	if state != nostrStateEnded {
		talkMS = 0 // the duration of records of calls that never connected is always 0
	}
	content, tags := dmCallContentAndTags(state, c, talkMS)
	return nostrRecord{content: content, tags: tags, kind: evKind, ttlSecs: ttlSecs}, nil
}

// ephemeralFor takes the burn-after-reading configuration of the conversation; not connected / query failed are treated as not enabled:
// the record still leaves a trace, it just does not disappear automatically (better to keep too much than to lose one).
// The client version of the caller plays no part: a conversation with burn-after-reading on always gets a disappearing record.
func (n *NostrServer) ephemeralFor(ctx *apicontext.ApiContext, c *call.Call) int64 {
	if n.ephemeral == nil {
		return 0
	}
	ttl, err := n.ephemeral.CallEphemeralConfig(ctx, c)
	if err != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", c.CallID)).
			Warnf("[Nostr] ephemeral config lookup failed, publishing as normal record: %s", log.SafeErr(err))
		return 0
	}
	if ttl <= 0 {
		return 0
	}
	return ttl
}

// nostrCallState maps the server terminal reason to the record state.
// An empty string means this reason publishes no record.
func nostrCallState(c *call.Call) string {
	if c.CallType == call.CallTypeGroup {
		switch c.EndReason {
		case call.ReasonEmptyTimeout, call.ReasonRoomExpired, call.ReasonRoomUnavailable,
			call.ReasonMeetingEnded, call.ReasonHangup, call.ReasonNetwork, call.ReasonProviderUnavailable:
			return nostrStateEnded
		case call.ReasonCreateFailed, call.ReasonFirstJoinTimeout:
			return ""
		}
		return nostrStateEnded
	}
	switch c.EndReason {
	case call.ReasonReject:
		return nostrStateDeclined
	case call.ReasonCancel:
		return nostrStateCanceled
	case call.ReasonTimeout:
		return nostrStateTimeout
	case call.ReasonBusy:
		return nostrStateBusy
	case call.ReasonCreateFailed, call.ReasonFirstJoinTimeout:
		return ""
	}
	// All other reasons (hangup / network / room_expired / meeting_ended / join_timeout / caller_left /
	// room_unavailable / callee_unreachable / provider_unavailable) are always split by **whether the call was ever connected**:
	// only a call that was CONNECTED (connected_at has a value) is "ended + duration" (the duration is shown only for a normal hang-up
	// after connection). When the callee has just answered and the caller hangs up at the same time -> ANSWERED ->
	// ENDED (hangup), it used to be mapped to ended by reason and the chat showed "Call 00:00"; now a call that never connected is
	// canceled. Failures of calls that never connected have no separate text in the existing format and are uniformly presented as "cancelled".
	if c.ConnectedAt > 0 {
		return nostrStateEnded
	}
	return nostrStateCanceled
}

// dmCallContentAndTags assembles a 1v1 call record (the existing GetDMCallContentAndTags format).
// The duration is not computed here: EndedAt-ConnectedAt contains the server convergence delay (about +10s on the leave fallback),
// and the real duration is passed in by the worker after computing the overlap of both parties in the room from call_sessions (talkDurationMS).
// The unit is milliseconds.
func dmCallContentAndTags(state string, c *call.Call, talkMS int64) (string, nostr.Tags) {
	content, callType := "voice call", "voice"
	if c.IsVideo {
		content, callType = "video call", "video"
	}
	extra, _ := json.Marshal(dmExtra{
		ChatCallState: state,
		ChatCallType:  callType,
		Duration:      talkMS,
		Caller:        c.CallerPubkey,
		Callee:        c.CalleePubkey,
	})
	return content, nostr.Tags{
		// i is the identifier of this 1v1 conversation: sha256 (the two pubkeys
		// sorted and concatenated), with the same role as ["id", groupId] in a group record. It is **always present**, whether or not burn-after-reading is on:
		// the chatId returned by the burn-after-reading configuration endpoint is the same value, so it need not be fetched from there again.
		{"i", dmChatID(c.CallerPubkey, c.CalleePubkey)},
		{"p", c.CallerPubkey},
		{"p", c.CalleePubkey},
		{"msg_type", nostrMsgTypeDM},
		{"extra", string(extra)},
	}
}

// dmChatID derives the 1v1 conversation identifier: sha256 of the two pubkeys sorted and concatenated (independent of the order of the two parties).
func dmChatID(a, b string) string {
	keys := []string{a, b}
	sort.Strings(keys)
	sum := sha256.Sum256([]byte(keys[0] + keys[1]))
	return hex.EncodeToString(sum[:])
}

// groupCallContentAndTags assembles a group call record (the existing GetGroupCallContentAndTags format).
// The p tag holds the gen pubkey of the group, provided by the conversation service; when it cannot be obtained it is left empty (as before, only logged and not blocking).
func groupCallContentAndTags(state string, c *call.Call, genPubkey string, joined []string) (string, nostr.Tags) {
	extra, _ := json.Marshal(groupExtra{
		ChatCallState: state,
		ChatCallType:  "group",
		Caller:        c.CallerPubkey,
		Joined:        joined,
	})
	return "group call", nostr.Tags{
		{"id", c.GroupID},
		{"p", genPubkey},
		{"msg_type", nostrMsgTypeGroup},
		// nonce: two group messages with the same content in the same second would collide on id (a rumor carries no randomness),
		// and relay deduplication by id would swallow the later one. A 10-digit random number.
		{"nonce", strconv.FormatInt(1_000_000_000+rand.Int63n(9_000_000_000), 10)},
		{"extra", string(extra)},
		{"version", nostrServerTagVersion},
		// replace: for a message sent by the server on behalf of someone, the client uses it in place of event.pubkey to render "who sent this message".
		// A group call record is sent on behalf of the **initiator**.
		{"replace", c.CallerPubkey},
	}
}

// outgoingEvent turns a record into the event that is really delivered to the relay:
// for 1v1 it is the signed plaintext event itself; for a group record it is the 1059 obtained by putting it as a rumor into an NIP-59 gift wrap.
func (n *NostrServer) outgoingEvent(rec nostrRecord) (nostr.Event, error) {
	// pubkey is taken from the configuration; when not configured it is derived from the signing private key: a group rumor is not signed, and an empty pubkey
	// would be omitted by go-nostr when serializing and the record would lack this field (a 1v1 event overwrites it when signing anyway).
	pub := n.config.Nostr.RequestPubkey
	if pub == "" {
		var err error
		if pub, err = nostr.GetPublicKey(n.config.Nostr.RequestPrikey); err != nil {
			// The error text of the key functions may quote a byte of the private key, so it is not passed on.
			return nostr.Event{}, errors.New("nostr: derive pubkey failed (check the configured signing key)")
		}
	}
	inner := nostr.Event{
		PubKey:    pub,
		CreatedAt: nostr.Now(),
		Kind:      rec.kind,
		Tags:      rec.tags,
		Content:   rec.content,
	}
	if rec.wrapTo == "" {
		inner.Tags = append(inner.Tags, disappearingTags(rec.ttlSecs)...)
		if err := inner.Sign(n.config.Nostr.RequestPrikey); err != nil {
			return nostr.Event{}, errors.New("nostr: sign event failed (check the configured signing key)")
		}
		return inner, nil
	}

	// A rumor is not signed (as defined by NIP-59), but its id is still given: the client deduplicates by it after unwrapping.
	inner.ID = inner.GetID()
	convKey, err := nip44.GenerateConversationKey(rec.wrapTo, n.config.Nostr.RequestPrikey)
	if err != nil {
		// go-nostr's error text quotes the private key (k = 0 or k >= n) and the full public key, so it is never passed on or logged.
		return nostr.Event{}, errors.New("nostr: conversation key failed (check the configured signing key and the group gen pubkey)")
	}
	gw, err := nip59.GiftWrap(inner, rec.wrapTo,
		func(plaintext string) (string, error) { return nip44.Encrypt(plaintext, convKey) },
		func(e *nostr.Event) error {
			// go-nostr also randomly rolls the time of the seal back by up to 6 hours (NIP-59 protection against time correlation).
			// Clients always use the current time for all three layers, and this is aligned with it.
			e.CreatedAt = nostr.Now()
			return e.Sign(n.config.Nostr.RequestPrikey)
		},
		func(gw *nostr.Event) {
			// k lets the client know without decrypting that the wrap holds a group message; the three burn-after-reading tags are also put on the wrap:
			// the relay recognizes only this layer, and putting them on the rumor is the same as not putting them.
			gw.Tags = append(gw.Tags, nostr.Tag{"k", strconv.Itoa(rec.kind)})
			gw.Tags = append(gw.Tags, disappearingTags(rec.ttlSecs)...)
			// go-nostr by default randomly rolls the time of the wrap back by up to 6 hours (NIP-59 protection against time correlation).
			// It is set back to the current time here: clients pull incrementally by since, and a wrap whose time was rolled back would be missed altogether.
			gw.CreatedAt = nostr.Now()
		})
	if err != nil {
		return nostr.Event{}, errors.New("nostr: gift wrap failed (check the configured signing key)")
	}
	return gw, nil
}

// disappearingTags are the three burn-after-reading tags; empty when ttlSecs<=0.
// expiration keeps nostrEphemeralGrace more than ttl: the relay side retains it as a safety net for offline devices to pull later,
// and the client counts down by itself from the ttl tag (existing behaviour).
func disappearingTags(ttlSecs int64) nostr.Tags {
	if ttlSecs <= 0 {
		return nil
	}
	expireAt := time.Now().Add(time.Duration(ttlSecs)*time.Second + nostrEphemeralGrace).Unix()
	return nostr.Tags{
		{"l", "disappearing"},
		{"expiration", strconv.FormatInt(expireAt, 10)},
		{"ttl", strconv.FormatInt(ttlSecs, 10)},
	}
}

// sendEvent publishes to all relays. Unlike the existing behaviour, the failure of a single relay **does not interrupt** the other relays,
// and an error is returned only when all fail (the existing behaviour is fail-fast, where one dead relay stops all relays from receiving).
func (n *NostrServer) sendEvent(ctx *apicontext.ApiContext, callID string, rec nostrRecord) error {
	event, err := n.outgoingEvent(rec)
	if err != nil {
		return err
	}
	kind := event.Kind

	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", callID))
	relays := n.relays()
	var errs []error
	published := 0
	for _, relayURL := range relays {
		if err := n.publishTo(ctx, relayURL, &event); err != nil {
			// The relay detail is part of the returned / summarised error; the worker logs a total failure once.
			logger.Debugf("[Nostr] publish to relay failed relay=%s kind=%d: %s", log.Scrub(relayURL), kind, log.SafeErr(err))
			errs = append(errs, fmt.Errorf("%s: %s", log.Scrub(relayURL), log.SafeErr(err)))
			continue
		}
		published++
	}
	if published == 0 {
		return fmt.Errorf("nostr: all %d relays failed: %w", len(relays), errors.Join(errs...))
	}
	if len(errs) > 0 {
		// Partial success counts as success: the record is already on the network, and a redelivery would produce duplicate entries.
		logger.Warnf("[Nostr] publish partially failed ok=%d failed=%d kind=%d first=%s", published, len(errs), kind, errs[0])
	}
	return nil
}

func (n *NostrServer) publishTo(ctx *apicontext.ApiContext, relayURL string, event *nostr.Event) error {
	connTimeout := nostrDefaultConnTimeout
	if s := n.config.Nostr.ConnTimeoutSec; s > 0 {
		connTimeout = time.Duration(s) * time.Second
	}
	publishTimeout := nostrDefaultPublishTimeout
	if s := n.config.Nostr.PublishTimeoutSec; s > 0 {
		publishTimeout = time.Duration(s) * time.Second
	}

	connCtx, cancelConn := context.WithTimeout(ctx, connTimeout)
	defer cancelConn()
	relay, err := nostr.RelayConnect(connCtx, relayURL,
		nostr.WithRequestHeader(http.Header{"User-Agent": []string{nostrRelayUserAgent}}))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() {
		if err := relay.Close(); err != nil {
			log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
				Debugf("[Nostr] relay close failed relay=%s: %s", log.Scrub(relayURL), log.SafeErr(err))
		}
	}()

	pubCtx, cancelPub := context.WithTimeout(ctx, publishTimeout)
	defer cancelPub()
	if err := relay.Publish(pubCtx, *event); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	return nil
}

// RegisterNostrSources connects the conversation service to Nostr: the group gen pubkey and the burn-after-reading configuration are both provided by it.
func RegisterNostrSources(n *NostrServer, conv *ConversationService) {
	n.SetGroupKeySource(conv)
	n.SetEphemeralSource(conv)
}
