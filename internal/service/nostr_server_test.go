package service

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nbd-wtf/go-nostr"
	"github.com/nbd-wtf/go-nostr/nip44"
	"github.com/nbd-wtf/go-nostr/nip59"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

func tagValue(tags nostr.Tags, key string) string {
	for _, t := range tags {
		if len(t) >= 2 && t[0] == key {
			return t[1]
		}
	}
	return ""
}

func tagValues(tags nostr.Tags, key string) []string {
	var out []string
	for _, t := range tags {
		if len(t) >= 2 && t[0] == key {
			out = append(out, t[1])
		}
	}
	return out
}

// Terminal state -> record state mapping. A wrong mapping would make the chat page show the wrong call result text.
func TestNostrCallStateMapping(t *testing.T) {
	dm := func(r call.EndReason) *call.Call {
		return &call.Call{CallType: call.CallTypeOneToOne, EndReason: r}
	}
	connected := func(r call.EndReason) *call.Call {
		return &call.Call{CallType: call.CallTypeOneToOne, EndReason: r, ConnectedAt: 1}
	}
	group := func(r call.EndReason) *call.Call {
		return &call.Call{CallType: call.CallTypeGroup, EndReason: r}
	}
	for _, tc := range []struct {
		name string
		c    *call.Call
		want string
	}{
		{"callee declines", dm(call.ReasonReject), nostrStateDeclined},
		{"caller cancels", dm(call.ReasonCancel), nostrStateCanceled},
		{"nobody answers", dm(call.ReasonTimeout), nostrStateTimeout},
		// Busy must not be merged into timeout: that is "nobody answered" and is not the same as "busy, unanswered".
		{"the other party is busy", dm(call.ReasonBusy), nostrStateBusy},
		{"normal hang-up", connected(call.ReasonHangup), nostrStateEnded},
		{"network interruption", connected(call.ReasonNetwork), nostrStateEnded},
		{"room expired", connected(call.ReasonRoomExpired), nostrStateEnded},
		{"media session ended", connected(call.ReasonMeetingEnded), nostrStateEnded},
		{"room unavailable after connection", connected(call.ReasonRoomUnavailable), nostrStateEnded},
		// Only a call that was CONNECTED is "ended + duration"; hanging up after accepting without connecting -> canceled.
		{"hang-up after accepting without connecting", dm(call.ReasonHangup), nostrStateCanceled},
		{"network interruption after accepting without connecting", dm(call.ReasonNetwork), nostrStateCanceled},
		{"room expired without connecting", dm(call.ReasonRoomExpired), nostrStateCanceled},
		{"media session ended without connecting", dm(call.ReasonMeetingEnded), nostrStateCanceled},
		{"not in the room after accepting", dm(call.ReasonJoinTimeout), nostrStateCanceled},
		{"caller left abnormally", dm(call.ReasonCallerLeft), nostrStateCanceled},
		{"room unavailable", dm(call.ReasonRoomUnavailable), nostrStateCanceled},
		{"callee unreachable", dm(call.ReasonCalleeUnreach), nostrStateCanceled},
		// Outside the publish window: for the user "the call was never really placed", and the chat page leaves no trace.
		{"room creation failed, not published", dm(call.ReasonCreateFailed), ""},
		{"caller never joined the room, not published", dm(call.ReasonFirstJoinTimeout), ""},
		{"group empty-room timeout", group(call.ReasonEmptyTimeout), nostrStateEnded},
		{"group room expired", group(call.ReasonRoomExpired), nostrStateEnded},
		{"group room creation failed, not published", group(call.ReasonCreateFailed), ""},
		// Fallback terminal state when the provider stays unavailable: a call that connected counts as ended, and one that never connected follows the same basis as the other failures of calls that never connected.
		{"provider unavailable (never connected)", dm(call.ReasonProviderUnavailable), nostrStateCanceled},
		{"provider unavailable (connected)", &call.Call{CallType: call.CallTypeOneToOne,
			EndReason: call.ReasonProviderUnavailable, ConnectedAt: 1}, nostrStateEnded},
		{"group provider unavailable", group(call.ReasonProviderUnavailable), nostrStateEnded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := nostrCallState(tc.c); got != tc.want {
				t.Fatalf("want %q, got %q", tc.want, got)
			}
		})
	}
}

// The duration is computed by the worker as the overlap of both parties in the room and passed in (talkDurationMS), and the publisher puts it into
// extra as is (in **milliseconds**; the field of the same name in the legacy system is in seconds, so if a client parses it as seconds start investigating here);
// the tests of the computation are in call_talk_duration_test.go.

// The content / tags / extra of a 1v1 record must match the existing format field by field, otherwise the client cannot render the entry.
func TestDMCallContentAndTags(t *testing.T) {
	c := &call.Call{
		CallType: call.CallTypeOneToOne, IsVideo: true,
		CallerPubkey: "caller-pk", CalleePubkey: "callee-pk",
		ConnectedAt: 1000, EndedAt: 91000,
	}
	content, tags := dmCallContentAndTags(nostrStateEnded, c, 90000)
	if content != "video call" {
		t.Fatalf("content: want %q, got %q", "video call", content)
	}
	if got := tagValues(tags, "p"); len(got) != 2 || got[0] != "caller-pk" || got[1] != "callee-pk" {
		t.Fatalf("p tags must be [caller, callee] in order, got %v", got)
	}
	if got := tagValue(tags, "msg_type"); got != nostrMsgTypeDM {
		t.Fatalf("msg_type: want %q, got %q", nostrMsgTypeDM, got)
	}
	// i is always present: it is the 1v1 conversation identifier (sha256 of the two sorted pubkeys concatenated), independent of whether burn-after-reading is on.
	if got, want := tagValue(tags, "i"), dmChatID("caller-pk", "callee-pk"); got != want {
		t.Fatalf("i tag: want %q, got %q", want, got)
	}
	if tagValue(tags, "i") != dmChatID("callee-pk", "caller-pk") {
		t.Fatal("i must be independent of the order of the two parties")
	}

	var extra dmExtra
	if err := json.Unmarshal([]byte(tagValue(tags, "extra")), &extra); err != nil {
		t.Fatalf("extra must be valid JSON: %v", err)
	}
	if extra.ChatCallState != nostrStateEnded || extra.ChatCallType != "video" {
		t.Fatalf("extra state/type: %+v", extra)
	}
	if extra.Duration != 90000 {
		t.Fatalf("duration must pass through unchanged (milliseconds): want 90000, got %d", extra.Duration)
	}
	if extra.Caller != "caller-pk" || extra.Callee != "callee-pk" {
		t.Fatalf("extra caller/callee: %+v", extra)
	}

	// A voice call uses a different text.
	c.IsVideo = false
	content, tags = dmCallContentAndTags(nostrStateDeclined, c, 0)
	if content != "voice call" {
		t.Fatalf("content: want %q, got %q", "voice call", content)
	}
	if got := tagValue(tags, "i"); got != dmChatID("caller-pk", "callee-pk") {
		t.Fatalf("the i tag is always present and independent of the state, got %q", got)
	}
	_ = json.Unmarshal([]byte(tagValue(tags, "extra")), &extra)
	if extra.ChatCallType != "voice" {
		t.Fatalf("extra type: want voice, got %q", extra.ChatCallType)
	}
}

// A group record puts the groupId in the id tag and the group gen pubkey in the p tag (not a member pubkey), with msg_type 12.
func TestGroupCallContentAndTags(t *testing.T) {
	c := &call.Call{
		CallType: call.CallTypeGroup, GroupID: "group-1", CallerPubkey: "caller-pk",
	}
	content, tags := groupCallContentAndTags(nostrStateEnded, c, "gen-pk", []string{"u1", "u2"})
	if content != "group call" {
		t.Fatalf("content: want %q, got %q", "group call", content)
	}
	if got := tagValue(tags, "id"); got != "group-1" {
		t.Fatalf("a group record puts the groupId in the id tag (not i), got %q", got)
	}
	if got := tagValue(tags, "p"); got != "gen-pk" {
		t.Fatalf("the p tag must be the group gen pubkey, got %q", got)
	}
	if got := tagValue(tags, "msg_type"); got != nostrMsgTypeGroup {
		t.Fatalf("msg_type: want %q, got %q", nostrMsgTypeGroup, got)
	}
	// nonce keeps two group messages with "the same second + the same content" from colliding on id, otherwise relay deduplication would swallow the later one.
	if got := tagValue(tags, "nonce"); len(got) != 10 {
		t.Fatalf("nonce should be a 10-digit random number, got %q", got)
	}
	// version = 1.0.0, the lowest client version: a client treats a message whose version > its own version as "an upgrade is needed to view it".
	if got := tagValue(tags, "version"); got != "1.0.0" {
		t.Fatalf("version: want %q, got %q", "1.0.0", got)
	}
	// replace decides "who sent it" as the client renders this message sent on behalf of someone: for a group call record it is the initiator,
	// not the server pubkey.
	if got := tagValue(tags, "replace"); got != "caller-pk" {
		t.Fatalf("replace must be the initiator pubkey, got %q", got)
	}

	var extra groupExtra
	if err := json.Unmarshal([]byte(tagValue(tags, "extra")), &extra); err != nil {
		t.Fatalf("extra must be valid JSON: %v", err)
	}
	if extra.ChatCallState != nostrStateEnded || extra.ChatCallType != "group" || extra.Caller != "caller-pk" {
		t.Fatalf("group extra: %+v", extra)
	}
	// joined is "who has been in": members not in it are rendered from it as "did not join this group call".
	// A group record is a single event shared by the whole group, and without this list there is no way to tell who did not come in.
	if len(extra.Joined) != 2 || extra.Joined[0] != "u1" || extra.Joined[1] != "u2" {
		t.Fatalf("group extra must carry the joined list, got %+v", extra.Joined)
	}
}

// When relay / private key are not configured it only warns and returns no error: the worker marks the task DONE,
// which is a deliberate degradation (to keep the task table from retrying forever in an environment that is not connected), but it must leave a log trace.
func TestPublishCallRecordSkipsWhenNotConfigured(t *testing.T) {
	n := NewNostrServer(testEnvWithoutNostr())
	if err := n.PublishCallRecord(apicontext.New(), &call.Call{
		CallID: "c1", CallType: call.CallTypeOneToOne, EndReason: call.ReasonHangup,
	}, call.RecordEnded, 0, nil); err != nil {
		t.Fatalf("no error should be returned when not configured (otherwise the task table would back off and retry forever): %v", err)
	}
}

// If a terminal state that must not be published is enqueued by mistake, it must report an error rather than silently send a wrong record.
func TestBuildEventRejectsNonPublishableReason(t *testing.T) {
	n := NewNostrServer(testEnvWithNostr())
	_, err := n.buildEvent(apicontext.New(), &call.Call{
		CallType: call.CallTypeOneToOne, EndReason: call.ReasonCreateFailed,
	}, call.RecordEnded, 0, nil)
	if err == nil {
		t.Fatal("create_failed is outside the publish window and must report an error that exposes the inconsistent enqueue basis")
	}
}

// ---------- burn-after-reading ----------

// fakeEphemeral records the calls that were queried and returns the configuration as preset.
type fakeEphemeral struct {
	ttl   int64
	err   error
	calls int
}

func (f *fakeEphemeral) CallEphemeralConfig(_ *apicontext.ApiContext, _ *call.Call) (int64, error) {
	f.calls++
	return f.ttl, f.err
}

// The conversation identifier of a 1v1 call is sha256 (the two pubkeys sorted and concatenated), independent of the order.
// It is **not** the conversationId: mixing the two would make the client attach the call record to the wrong conversation.
func TestDMChatID(t *testing.T) {
	a := "aaaa111111111111111111111111111111111111111111111111111111111111"
	b := "bbbb222222222222222222222222222222222222222222222222222222222222"

	id1, id2 := dmChatID(a, b), dmChatID(b, a)
	if id1 != id2 {
		t.Fatalf("must be independent of the order of the two parties: %q vs %q", id1, id2)
	}
	if len(id1) != 64 {
		t.Fatalf("should be a 64-character hex of sha256, got %d characters", len(id1))
	}
	if id1 == a || id1 == b {
		t.Fatal("must not simply return the pubkey of one party")
	}
	if dmChatID(a, a) == id1 {
		t.Fatal("different participant combinations must derive different chatIds")
	}
}

// Burn-after-reading on: a DM goes with kind 1404 and carries the i tag (the derived chatId, not the conversationId).
func TestBuildEventDMEphemeral(t *testing.T) {
	n := NewNostrServer(testEnvWithNostr())
	eph := &fakeEphemeral{ttl: 86400}
	n.SetEphemeralSource(eph)

	c := &call.Call{
		CallType: call.CallTypeOneToOne, ConversationID: "conv-should-not-be-used",
		CallerPubkey: "caller-pk", CalleePubkey: "callee-pk",
		EndReason: call.ReasonHangup, ConnectedAt: 1000, EndedAt: 2000,
	}
	rec, err := n.buildEvent(apicontext.New(), c, call.RecordEnded, 0, nil)
	if err != nil {
		t.Fatalf("buildEvent: %v", err)
	}
	if rec.kind != nostrKindDMEphemeral {
		t.Fatalf("kind: want %d, got %d", nostrKindDMEphemeral, rec.kind)
	}
	if rec.ttlSecs != 86400 {
		t.Fatalf("ttl: want 86400, got %d", rec.ttlSecs)
	}
	if rec.wrapTo != "" {
		t.Fatalf("a 1v1 record is delivered directly in plaintext and does not go into a gift wrap, got wrapTo=%q", rec.wrapTo)
	}
	if got := tagValue(rec.tags, "i"); got != dmChatID("caller-pk", "callee-pk") {
		t.Fatalf("the i tag takes the locally derived conversation identifier, got %q", got)
	}
	if tagValue(rec.tags, "i") == c.ConversationID {
		t.Fatal("the i tag must not be the conversationId")
	}
}

// Group burn-after-reading: the kind of the rumor is always 3042 (there is no "group burn-after-reading kind"),
// l/expiration/ttl are attached to the gift wrap layer, and the rumor carries no i tag.
func TestBuildEventGroupEphemeral(t *testing.T) {
	n := NewNostrServer(testEnvWithNostr())
	n.SetEphemeralSource(&fakeEphemeral{ttl: 3600})
	n.SetGroupKeySource(fakeGroupKeys{pubkey: "gen-pk"})

	c := &call.Call{
		CallType: call.CallTypeGroup, GroupID: "group-1",
		CallerPubkey: "caller-pk", EndReason: call.ReasonEmptyTimeout,
	}
	rec, err := n.buildEvent(apicontext.New(), c, call.RecordEnded, 0, nil)
	if err != nil {
		t.Fatalf("buildEvent: %v", err)
	}
	if rec.kind != nostrKindGroupRumor {
		t.Fatalf("kind: want %d, got %d", nostrKindGroupRumor, rec.kind)
	}
	if rec.ttlSecs != 3600 {
		t.Fatalf("ttl: want 3600, got %d", rec.ttlSecs)
	}
	if rec.wrapTo != "gen-pk" {
		t.Fatalf("a group record must be encrypted to the group gen pubkey, got %q", rec.wrapTo)
	}
	if v := tagValue(rec.tags, "i"); v != "" {
		t.Fatalf("a group rumor carries no i tag (the groupId is already in the id tag), got %q", v)
	}
	if tagValue(rec.tags, "id") != "group-1" {
		t.Fatal("the groupId must be written into the id tag")
	}
}

// When the group gen pubkey cannot be obtained it must report an error and retry: the gift wrap is encrypted to it, and without it not even the ciphertext can be produced
// ("send with an empty p" from the plaintext-event era would become a wrap that nobody can open under the new structure).
func TestBuildEventGroupRequiresGenPubkey(t *testing.T) {
	n := NewNostrServer(testEnvWithNostr())
	c := &call.Call{
		CallType: call.CallTypeGroup, GroupID: "group-1",
		CallerPubkey: "caller-pk", EndReason: call.ReasonEmptyTimeout,
	}
	if _, err := n.buildEvent(apicontext.New(), c, call.RecordEnded, 0, nil); err == nil {
		t.Fatal("a missing gen pubkey must report an error and be left to the worker to back off and retry")
	}
}

// Not enabled / not connected / query failed: all three cases must degrade to an ordinary record (leaving a trace comes first).
func TestBuildEventFallsBackToNormalKind(t *testing.T) {
	c := &call.Call{
		CallType: call.CallTypeOneToOne, CallerPubkey: "caller-pk",
		CalleePubkey: "callee-pk", EndReason: call.ReasonHangup,
	}
	for _, tc := range []struct {
		name string
		src  EphemeralConfigSource
	}{
		{"configuration source not connected", nil},
		{"conversation not enabled", &fakeEphemeral{ttl: 0}},
		{"query failed", &fakeEphemeral{err: errFakeEphemeral}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := NewNostrServer(testEnvWithNostr())
			if tc.src != nil {
				n.SetEphemeralSource(tc.src)
			}
			rec, err := n.buildEvent(apicontext.New(), c, call.RecordEnded, 0, nil)
			if err != nil {
				t.Fatalf("a query failure must not block publishing: %v", err)
			}
			if rec.kind != nostrKindDM {
				t.Fatalf("kind: want %d, got %d", nostrKindDM, rec.kind)
			}
			if rec.ttlSecs != 0 {
				t.Fatalf("ttl should be 0, got %d", rec.ttlSecs)
			}
			// i is always present: it is the conversation identifier, independent of whether burn-after-reading is on.
			if v := tagValue(rec.tags, "i"); v != dmChatID("caller-pk", "callee-pk") {
				t.Fatalf("the i tag is always present, got %q", v)
			}
		})
	}
}

var errFakeEphemeral = fakeEphemeralErr{}

type fakeEphemeralErr struct{}

func (fakeEphemeralErr) Error() string { return "moss ephemeral unavailable" }

// ---------- gift wrap (group records) ----------

type fakeGroupKeys struct{ pubkey string }

func (f fakeGroupKeys) GroupGenPubkey(*apicontext.ApiContext, string) (string, error) {
	return f.pubkey, nil
}

// testEnvWithRealKeys uses real key pairs: a gift wrap needs signing and nip44 encryption, which placeholder strings cannot do.
func testEnvWithRealKeys(t *testing.T) (config.Env, string, string) {
	t.Helper()
	serverPriv := nostr.GeneratePrivateKey()
	serverPub, err := nostr.GetPublicKey(serverPriv)
	if err != nil {
		t.Fatalf("server pubkey: %v", err)
	}
	genPriv := nostr.GeneratePrivateKey()
	genPub, err := nostr.GetPublicKey(genPriv)
	if err != nil {
		t.Fatalf("gen pubkey: %v", err)
	}
	cfg := config.Env{}
	cfg.Nostr = config.Nostr{
		RequestPubkey: serverPub, RequestPrikey: serverPriv,
		Relays: []string{"wss://relay.example"},
	}
	return cfg, genPriv, genPub
}

// What a group record sends out must be a kind 1059 gift wrap: plaintext never goes online, and only members who hold the group gen private key
// can open it; the outer layer keeps p (delivery index) and k (shows without decryption that it holds a group message).
func TestGroupRecordIsGiftWrapped(t *testing.T) {
	cfg, genPriv, genPub := testEnvWithRealKeys(t)
	n := NewNostrServer(cfg)
	n.SetGroupKeySource(fakeGroupKeys{pubkey: genPub})

	c := &call.Call{
		CallType: call.CallTypeGroup, GroupID: "group-1",
		CallerPubkey: "caller-pk", EndReason: call.ReasonHangup,
	}
	rec, err := n.buildEvent(apicontext.New(), c, call.RecordEnded, 0, []string{"u1"})
	if err != nil {
		t.Fatalf("buildEvent: %v", err)
	}
	gw, err := n.outgoingEvent(rec)
	if err != nil {
		t.Fatalf("outgoingEvent: %v", err)
	}

	if gw.Kind != nostr.KindGiftWrap {
		t.Fatalf("what is delivered to the relay should be a gift wrap of kind %d, got %d", nostr.KindGiftWrap, gw.Kind)
	}
	if tagValue(gw.Tags, "p") != genPub {
		t.Fatalf("the p tag of the wrap must be the group gen pubkey, got %q", tagValue(gw.Tags, "p"))
	}
	if got := tagValue(gw.Tags, "k"); got != "3042" {
		t.Fatalf("the k tag should be the group message kind 3042, got %q", got)
	}
	if gw.PubKey == cfg.Nostr.RequestPubkey {
		t.Fatal("the wrap must be signed with a one-time key, otherwise the server public key would be exposed directly on the relay")
	}
	if strings.Contains(gw.Content, "group-1") || strings.Contains(gw.Content, "caller-pk") {
		t.Fatal("the wrap body must be ciphertext")
	}
	// The time of the wrap must not be randomly rolled back: clients pull incrementally by since, and a wrap whose time was rolled back would be missed altogether.
	if delta := time.Now().Unix() - int64(gw.CreatedAt); delta < -5 || delta > 60 {
		t.Fatalf("the created_at of the gift wrap should be the current time, deviation %ds", delta)
	}
	if ok, err := gw.CheckSignature(); err != nil || !ok {
		t.Fatalf("the wrap signature is invalid: ok=%v err=%v", ok, err)
	}

	// A group member unwraps with the gen private key, and the rumor obtained must be the original call record.
	rumor, err := nip59.GiftUnwrap(gw, func(otherPub, ciphertext string) (string, error) {
		key, err := nip44.GenerateConversationKey(otherPub, genPriv)
		if err != nil {
			return "", err
		}
		return nip44.Decrypt(ciphertext, key)
	})
	if err != nil {
		t.Fatalf("a group member must be able to open this wrap: %v", err)
	}
	if rumor.Kind != nostrKindGroupRumor {
		t.Fatalf("rumor kind: want %d, got %d", nostrKindGroupRumor, rumor.Kind)
	}
	if rumor.PubKey != cfg.Nostr.RequestPubkey {
		t.Fatalf("after opening it must be recognizable as sent by the server on behalf of someone: got %q", rumor.PubKey)
	}
	if rumor.Content != "group call" || tagValue(rumor.Tags, "id") != "group-1" {
		t.Fatalf("the rumor content was altered: content=%q tags=%v", rumor.Content, rumor.Tags)
	}
}

// When nostr.RequestPubkey is not configured the pubkey of the rumor is derived from the signing private key, and the field must not be missing
// (a rumor is not signed, and an empty pubkey would be omitted by serialization).
func TestGroupRumorPubkeyFallsBackToDerived(t *testing.T) {
	cfg, genPriv, genPub := testEnvWithRealKeys(t)
	want := cfg.Nostr.RequestPubkey
	cfg.Nostr.RequestPubkey = ""
	n := NewNostrServer(cfg)
	n.SetGroupKeySource(fakeGroupKeys{pubkey: genPub})

	c := &call.Call{CallType: call.CallTypeGroup, GroupID: "group-1", CallerPubkey: "caller-pk", EndReason: call.ReasonHangup}
	rec, err := n.buildEvent(apicontext.New(), c, call.RecordEnded, 0, []string{"u1"})
	if err != nil {
		t.Fatalf("buildEvent: %v", err)
	}
	gw, err := n.outgoingEvent(rec)
	if err != nil {
		t.Fatalf("outgoingEvent: %v", err)
	}
	rumor, err := nip59.GiftUnwrap(gw, func(otherPub, ciphertext string) (string, error) {
		key, err := nip44.GenerateConversationKey(otherPub, genPriv)
		if err != nil {
			return "", err
		}
		return nip44.Decrypt(ciphertext, key)
	})
	if err != nil || rumor.PubKey != want {
		t.Fatalf("rumor pubkey: want %q, got %q (%v)", want, rumor.PubKey, err)
	}
}

// Group burn-after-reading: l/expiration/ttl must be attached to the **wrap**: the relay recognizes only that layer,
// and attaching them to the rumor is the same as not attaching them (the relay cannot see tags inside the ciphertext and would not delete on expiry).
func TestGroupGiftWrapCarriesDisappearingTags(t *testing.T) {
	cfg, _, genPub := testEnvWithRealKeys(t)
	n := NewNostrServer(cfg)
	n.SetGroupKeySource(fakeGroupKeys{pubkey: genPub})
	n.SetEphemeralSource(&fakeEphemeral{ttl: 3600})

	rec, err := n.buildEvent(apicontext.New(), &call.Call{
		CallType: call.CallTypeGroup, GroupID: "group-1",
		CallerPubkey: "caller-pk", EndReason: call.ReasonHangup,
	}, call.RecordEnded, 0, nil)
	if err != nil {
		t.Fatalf("buildEvent: %v", err)
	}
	if tagValue(rec.tags, "l") != "" {
		t.Fatal("the burn-after-reading tags must not appear on the rumor")
	}
	gw, err := n.outgoingEvent(rec)
	if err != nil {
		t.Fatalf("outgoingEvent: %v", err)
	}
	if tagValue(gw.Tags, "l") != "disappearing" || tagValue(gw.Tags, "ttl") != "3600" {
		t.Fatalf("the wrap must carry l/ttl: %v", gw.Tags)
	}
	// expiration keeps an extra grace over ttl, for offline devices to pull later.
	exp, err := strconv.ParseInt(tagValue(gw.Tags, "expiration"), 10, 64)
	if err != nil {
		t.Fatalf("expiration must be a 10-digit timestamp: %v", err)
	}
	if want := time.Now().Add(3600*time.Second + nostrEphemeralGrace).Unix(); exp < want-60 || exp > want+60 {
		t.Fatalf("expiration = ttl + %v grace, want≈%d got %d", nostrEphemeralGrace, want, exp)
	}
}

// A 1v1 record is still a plaintext event delivered directly: it does not go into a gift wrap, and the server public key is the author of the event.
func TestDMRecordStaysPlaintext(t *testing.T) {
	cfg, _, _ := testEnvWithRealKeys(t)
	n := NewNostrServer(cfg)

	rec, err := n.buildEvent(apicontext.New(), &call.Call{
		CallType: call.CallTypeOneToOne, CallerPubkey: "caller-pk",
		CalleePubkey: "callee-pk", EndReason: call.ReasonHangup,
	}, call.RecordEnded, 1000, nil)
	if err != nil {
		t.Fatalf("buildEvent: %v", err)
	}
	ev, err := n.outgoingEvent(rec)
	if err != nil {
		t.Fatalf("outgoingEvent: %v", err)
	}
	if ev.Kind != nostrKindDM {
		t.Fatalf("kind: want %d, got %d", nostrKindDM, ev.Kind)
	}
	if ev.PubKey != cfg.Nostr.RequestPubkey {
		t.Fatalf("a 1v1 record is signed by the server, got %q", ev.PubKey)
	}
	if ev.Content != "voice call" {
		t.Fatalf("content should be plaintext, got %q", ev.Content)
	}
}

// The created_at of all three layers of the gift wrap must be the current time: go-nostr by default randomly rolls the seal and the wrap back
// by up to 6 hours (NIP-59 protection against time correlation), while clients always use
// the current time for all three layers: a wrap that is rolled back would be missed altogether by clients pulling incrementally by since.
func TestGiftWrapLayersUseCurrentTime(t *testing.T) {
	cfg, genPriv, genPub := testEnvWithRealKeys(t)
	n := NewNostrServer(cfg)
	n.SetGroupKeySource(fakeGroupKeys{pubkey: genPub})

	rec, err := n.buildEvent(apicontext.New(), &call.Call{
		CallType: call.CallTypeGroup, GroupID: "group-1",
		CallerPubkey: "caller-pk", EndReason: call.ReasonHangup,
	}, call.RecordEnded, 0, nil)
	if err != nil {
		t.Fatalf("buildEvent: %v", err)
	}
	gw, err := n.outgoingEvent(rec)
	if err != nil {
		t.Fatalf("outgoingEvent: %v", err)
	}

	key, err := nip44.GenerateConversationKey(gw.PubKey, genPriv)
	if err != nil {
		t.Fatalf("conversation key: %v", err)
	}
	sealJSON, err := nip44.Decrypt(gw.Content, key)
	if err != nil {
		t.Fatalf("decrypt seal: %v", err)
	}
	var seal nostr.Event
	if err := json.Unmarshal([]byte(sealJSON), &seal); err != nil {
		t.Fatalf("seal json: %v", err)
	}
	now := time.Now().Unix()
	for name, at := range map[string]int64{"wrap": int64(gw.CreatedAt), "seal": int64(seal.CreatedAt)} {
		if delta := now - at; delta < -5 || delta > 60 {
			t.Fatalf("the created_at of %s should be the current time, deviation %ds", name, delta)
		}
	}
	if seal.Kind != nostr.KindSeal || len(seal.Tags) != 0 || seal.PubKey != cfg.Nostr.RequestPubkey {
		t.Fatalf("the seal must be kind 13 / no tags / signed by the server: %+v", seal)
	}
}

// The relay handshake identifies this service and claims no client version: nothing on the relay side depends on it.
func TestRelayHandshakeIdentifiesService(t *testing.T) {
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case got <- r.Header.Get("User-Agent"):
		default:
		}
		w.WriteHeader(http.StatusBadRequest) // no upgrade: getting the handshake headers is enough
	}))
	defer srv.Close()

	cfg := testEnvWithNostr()
	cfg.Nostr.Relays = []string{"ws" + strings.TrimPrefix(srv.URL, "http")}
	n := NewNostrServer(cfg)
	_ = n.publishTo(apicontext.New(), cfg.Nostr.Relays[0], &nostr.Event{Kind: nostrKindDM})

	select {
	case ua := <-got:
		if ua != nostrRelayUserAgent || strings.Contains(ua, "Version/") {
			t.Fatalf("the handshake UA must be %q without a Version/ segment, got %q", nostrRelayUserAgent, ua)
		}
	default:
		t.Fatal("the relay did not receive the handshake request")
	}
}

// Burn-after-reading follows the conversation setting only: 1v1 and group records disappear whenever the conversation
// has it on. The caller's client version is not stored and plays no part.
func TestEphemeralIgnoresClientVersion(t *testing.T) {
	for _, group := range []bool{false, true} {
		n := NewNostrServer(testEnvWithNostr())
		eph := &fakeEphemeral{ttl: 3600}
		n.SetEphemeralSource(eph)
		n.SetGroupKeySource(fakeGroupKeys{pubkey: "gen-pk"})

		c := &call.Call{
			CallType: call.CallTypeOneToOne, CallerPubkey: "caller-pk",
			CalleePubkey: "callee-pk", EndReason: call.ReasonHangup,
		}
		if group {
			c = &call.Call{
				CallType: call.CallTypeGroup, GroupID: "group-1",
				CallerPubkey: "caller-pk", EndReason: call.ReasonHangup,
			}
		}
		rec, err := n.buildEvent(apicontext.New(), c, call.RecordEnded, 0, nil)
		if err != nil {
			t.Fatalf("group=%t buildEvent: %v", group, err)
		}
		if rec.ttlSecs != 3600 || eph.calls != 1 {
			t.Fatalf("group=%t: want ttl 3600 after one lookup, got ttl %d after %d lookups", group, rec.ttlSecs, eph.calls)
		}
	}
}

// Group record created: one is sent on first activation (existing behaviour); a 1v1 call has none.
func TestBuildEventGroupCreated(t *testing.T) {
	n := NewNostrServer(testEnvWithNostr())
	n.SetGroupKeySource(fakeGroupKeys{pubkey: "gen-pk"})

	c := &call.Call{
		CallType: call.CallTypeGroup, GroupID: "group-1", CallerPubkey: "caller-pk",
		State: call.StateActive, // not yet terminal, no EndReason
	}
	rec, err := n.buildEvent(apicontext.New(), c, call.RecordCreated, 0, []string{"caller-pk"})
	if err != nil {
		t.Fatalf("buildEvent(created): %v", err)
	}
	if rec.kind != nostrKindGroupRumor || rec.wrapTo != "gen-pk" {
		t.Fatalf("created also goes through the 3042 gift wrap, got kind=%d wrapTo=%q", rec.kind, rec.wrapTo)
	}
	var extra groupExtra
	if err := json.Unmarshal([]byte(tagValue(rec.tags, "extra")), &extra); err != nil {
		t.Fatalf("extra: %v", err)
	}
	if extra.ChatCallState != nostrStateCreated {
		t.Fatalf("chat_call_state: want %q, got %q", nostrStateCreated, extra.ChatCallState)
	}
	if len(extra.Joined) != 1 || extra.Joined[0] != "caller-pk" {
		t.Fatalf("for created, joined is the people in the room at that moment, got %v", extra.Joined)
	}

	if _, err := n.buildEvent(apicontext.New(), &call.Call{
		CallType: call.CallTypeOneToOne, CallerPubkey: "a", CalleePubkey: "b", State: call.StateRinging,
	}, call.RecordCreated, 0, nil); err == nil {
		t.Fatal("a 1v1 call has no created record and must report an error")
	}
}

// go-nostr's key errors quote the private key and the full public key. Whatever goes wrong while building a group record
// (unusable signing key, unusable group gen pubkey), the error that leaves outgoingEvent carries neither.
func TestOutgoingEventErrorsCarryNoKeyMaterial(t *testing.T) {
	const genPub = "eeb5c2bd01b0e40c0ba7f3b1c61be3e7b8d2b6c5d0a1f2e3c4b5a6978899aabb"
	for name, tc := range map[string]struct{ priv, wrapTo string }{
		"zero private key":    {strings.Repeat("0", 64), genPub},
		"private key above n": {strings.Repeat("f", 64), genPub},
		"bad group pubkey":    {"9b0cf379ecc36f41ba00efe91f52f0a4eb411e855125a828a91e234f59e5e3b9", strings.Repeat("f", 64)},
	} {
		cfg := testEnvWithNostr()
		cfg.Nostr.RequestPubkey = strings.Repeat("1", 64)
		cfg.Nostr.RequestPrikey = tc.priv
		n := NewNostrServer(cfg)
		_, err := n.outgoingEvent(nostrRecord{kind: 3042, content: "x", wrapTo: tc.wrapTo})
		if err == nil {
			t.Fatalf("%s: want an error", name)
		}
		for _, secret := range []string{tc.priv, tc.wrapTo} {
			if strings.Contains(err.Error(), secret[:16]) {
				t.Fatalf("%s: the error quotes key material: %v", name, err)
			}
		}
	}
}
