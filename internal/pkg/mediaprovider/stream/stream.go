// Package stream is the Stream Video implementation of mediaprovider.Adapter:
// REST through getstream-go v7 (create room / look up room / in-room snapshot / end / kick), locally signed HS256 call tokens,
// and webhook verification and translation (webhook.go).
//
// Semantic differences from the domain port (each is noted on the corresponding method):
//   - No room URL: RoomRef.URL uses the derivable placeholder "stream://<callType>/<callId>",
//     only to satisfy the service-layer criterion "room_url non-empty = room ready" and the client contract.
//   - No enforce_unique_user_ids: a single connection relies on a cooperative client leave + Eject as the fallback.
//   - No absolute room expiry: only max_duration_seconds is set; the absolute deadline is still enforced by the server deadline scan + DeleteRoom.
package stream

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	getstream "github.com/GetStream/getstream-go/v7"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

type Config struct {
	APIKey string
	// APISecret is used both as the call token signing key and as the webhook HMAC key; if missing, start-up fails fast.
	APISecret    string
	CallType     string
	SystemUserID string
	// An empty APIBase uses the SDK default; tests point it at httptest.
	APIBase string

	HTTPClient *http.Client
}

type Stream struct {
	cfg    Config
	client *getstream.Stream
}

// NewStream is the fx constructor entry.
func NewStream(cfg config.Env) (*Stream, error) {
	return New(Config{
		APIKey:       cfg.Stream.APIKey,
		APISecret:    cfg.Stream.APISecret,
		CallType:     cfg.Stream.CallType,
		SystemUserID: cfg.Stream.SystemUserID,
		APIBase:      cfg.Stream.APIBase,
	})
}

// New builds the adapter. All four settings are required and a missing one fails start-up: when they are missing the API does not report errors,
// it only shows up as clients being refused when joining a room or every webhook failing signature verification.
// No outbound probe at start-up: Stream has no signing parameters that must be fetched remotely.
func New(cfg Config) (*Stream, error) {
	switch {
	case strings.TrimSpace(cfg.APIKey) == "":
		return nil, errors.New("stream: APIKey required (fail-fast)")
	case strings.TrimSpace(cfg.APISecret) == "":
		return nil, errors.New("stream: APISecret required (fail-fast)")
	case strings.TrimSpace(cfg.CallType) == "":
		return nil, errors.New("stream: CallType required (fail-fast)")
	case strings.TrimSpace(cfg.SystemUserID) == "":
		return nil, errors.New("stream: SystemUserID required (fail-fast)")
	}
	// An own http.Client (instead of the SDK default one) is used only to attach the per-call REST log (endpoint / status / duration);
	// with an own client the SDK WithTimeout has no effect, so the timeout is set here.
	hc := &http.Client{Timeout: 10 * time.Second}
	if cfg.HTTPClient != nil {
		c := *cfg.HTTPClient
		hc = &c
	}
	hc.Transport = mediaprovider.LoggingTransport{Provider: mediaprovider.ProviderStream, Base: hc.Transport}
	// The SDK's own lines (client initialized, failed requests) go through the service logger at DEBUG: every failed
	// call is logged once by the caller with the call id.
	opts := []getstream.ClientOption{getstream.WithHTTPClient(hc), getstream.WithLogger(sdkLogger{})}
	if cfg.APIBase != "" {
		opts = append(opts, getstream.WithBaseUrl(strings.TrimRight(cfg.APIBase, "/")))
	}
	c, err := getstream.NewClient(cfg.APIKey, cfg.APISecret, opts...)
	if err != nil {
		return nil, fmt.Errorf("stream: new client: %w", err)
	}
	return &Stream{cfg: cfg, client: c}, nil
}

// roomURL is the placeholder join address of a Stream room (Stream has no URL concept).
// It can be derived from callType + callId, so a client receiving it can also check that it is consistent with mediaConfig.
func (a *Stream) roomURL(callID string) string {
	return "stream://" + a.cfg.CallType + "/" + callID
}

// cid is the global call identifier of Stream "<type>:<id>" (same form as call_cids of the token and call_cid of the webhook).
func (a *Stream) cid(callID string) string { return a.cfg.CallType + ":" + callID }

// sdkError wraps an error of the Stream SDK for the logs: the error text of the SDK carries the Stream response message
// (it may name user ids) or the whole request URL, so only the status, the Stream error code and the transport error type are kept in the text.
// errors.Is / errors.As still reach the original error through Unwrap.
type sdkError struct {
	op   string
	desc string
	err  error
}

func (e *sdkError) Error() string { return e.op + ": " + e.desc }
func (e *sdkError) Unwrap() error { return e.err }

func wrapSDKError(op string, err error) error {
	var se *getstream.StreamError
	if errors.As(err, &se) {
		return &sdkError{op: op, desc: fmt.Sprintf("status=%d code=%d type=%q", se.StatusCode, se.Code, se.ErrorType), err: err}
	}
	var ue *url.Error
	if errors.As(err, &ue) && ue.Err != nil {
		return &sdkError{op: op, desc: ue.Err.Error(), err: err}
	}
	return fmt.Errorf("%s: %w", op, err)
}

// sdkLogger routes the GetStream SDK logger to the service logger at DEBUG, scrubbed (an SDK line can quote a request URL).
type sdkLogger struct{}

func (sdkLogger) Debug(format string, v ...interface{}) { sdkLine(format, v...) }
func (sdkLogger) Info(format string, v ...interface{})  { sdkLine(format, v...) }
func (sdkLogger) Warn(format string, v ...interface{})  { sdkLine(format, v...) }
func (sdkLogger) Error(format string, v ...interface{}) { sdkLine(format, v...) }

func sdkLine(format string, v ...interface{}) {
	log.Debugf("[Stream][sdk] %s", log.Scrub(fmt.Sprintf(format, v...)))
}

func isNotFound(err error) bool {
	var se *getstream.StreamError
	return errors.As(err, &se) && se.StatusCode == http.StatusNotFound
}

// CreateRoom creates the call (GetOrCreate: an existing call with the same name is returned, so it is naturally idempotent and needs no 409 lookup).
//
// Stream users are registered for spec.Members (upsertUsers) **concurrently** with creating the call: the two requests do not depend on each other,
// so the total latency is that of the slower one, not the sum. A failed registration is only logged and does not fail the room creation: when the client runs connectUser
// Stream also creates the user from the user_id in the token; pre-registration only removes the window of 404s caused by "the user does not exist yet when referenced"
// (for example the callee joining the room before their first connection).
//
// ring / notify are explicitly turned off: incoming-call notification is the job of this service's Switchboard / Push, and if Stream pushed it again
// the phone would ring twice. created_by_id is the system user (a server-created room has no "real initiator" session).
// ExpiresAt can only be converted to max_duration_seconds (counted from the session start), not an absolute expiry:
// the absolute deadline is enforced by the server deadline scan + DeleteRoom (not equivalent to an absolute room expiry).
// UniqueUserIDs / IsVideo / Fresh have no counterpart on Stream and are ignored; Members is used only to pre-register users.
func (a *Stream) CreateRoom(ctx *apicontext.ApiContext, spec mediaprovider.RoomSpec) (mediaprovider.RoomRef, error) {
	limits := &getstream.LimitsSettingsRequest{}
	if spec.MaxParticipants > 0 {
		limits.MaxParticipants = getstream.PtrTo(spec.MaxParticipants)
	}
	if !spec.ExpiresAt.IsZero() {
		if secs := int(time.Until(spec.ExpiresAt).Seconds()); secs > 0 {
			limits.MaxDurationSeconds = getstream.PtrTo(secs)
		}
	}
	upserted := make(chan error, 1)
	go func() {
		// A panic is logged with its stack and reported as a failed upsert (the channel always gets a value).
		uerr := errors.New("upsert call members panicked")
		log.Protect(log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", spec.Name)),
			"[Stream] upsert call members", func() { uerr = a.upsertUsers(ctx, spec.Members) })
		upserted <- uerr
	}()
	_, err := a.client.Video().GetOrCreateCall(ctx, a.cfg.CallType, spec.Name, &getstream.GetOrCreateCallRequest{
		Ring:   getstream.PtrTo(false),
		Notify: getstream.PtrTo(false),
		Data: &getstream.CallRequest{
			CreatedByID:      getstream.PtrTo(a.cfg.SystemUserID),
			SettingsOverride: &getstream.CallSettingsRequest{Limits: limits},
		},
	})
	if uerr := <-upserted; uerr != nil {
		log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", spec.Name)).
			Warnf("[Stream] upsert call members failed (client connect will create them): %s", log.SafeErr(uerr))
	}
	if err != nil {
		return mediaprovider.RoomRef{}, wrapSDKError("stream get-or-create call", err)
	}
	return mediaprovider.RoomRef{Name: spec.Name, URL: a.roomURL(spec.Name)}, nil
}

// upsertUsers registers Stream users with user objects that **contain only the id** (POST /users, one request).
//
// Only the id is sent and no profile data (names / avatars and other PII never leave this service): this service uses the pubkey as the Stream user id,
// and display data is taken by the client from its own profile source. UpdateUsers has overwrite semantics, so this is only valid because
// the client connectUser also sends only the id, so the Stream-side user
// has no other field that could be overwritten. If clients start to write profile data later, this must become lookup-then-create.
func (a *Stream) upsertUsers(ctx *apicontext.ApiContext, userIDs []string) error {
	users := make(map[string]getstream.UserRequest, len(userIDs))
	for _, id := range userIDs {
		if id != "" {
			users[id] = getstream.UserRequest{ID: id}
		}
	}
	if len(users) == 0 {
		return nil
	}
	if _, err := a.client.UpdateUsers(ctx, &getstream.UpdateUsersRequest{Users: users}); err != nil {
		return wrapSDKError("stream upsert users", err)
	}
	return nil
}

// Provision implements mediaprovider.Provisioner: pre-registers invitees when inviting during a group call (the service layer already calls it asynchronously).
// isVideo has no counterpart on Stream (audio / video is decided by the call type and the client).
func (a *Stream) Provision(ctx *apicontext.ApiContext, _ mediaprovider.RoomRef, _ bool, userIDs []string) error {
	return a.upsertUsers(ctx, userIDs)
}

// CredentialTTL implements mediaprovider.CredentialTTLPolicy: the call token is signed up to the room lifetime (roomExpiresAt)
// instead of the domain default of 60s.
//
// Why long: the Stream client SDK keeps the signalling WebSocket of the whole call with this token and presents it again on every reconnect (network switch /
// foreground and background). A 60s token would make any reconnect after the first minute fail, turning a short network
// glitch into a dropped call.
//
// Why it can be long (revocation does not rely on expiry):
//  1. call_cids limits the token to this one call, so it cannot be used to enter another call;
//  2. on a terminal state the room deletion task Ends this call, and the call type does not grant join-ended-call, so an ended call cannot be entered with the token;
//  3. unauthorized / late connections are revoked person by person with Eject (KickUser{block:true}), and after being blocked the same token cannot re-enter;
//  4. the upper bound is the product maximum lifetime of the room (1v1 2h / group 4h), not unlimited.
//
// When roomExpiresAt has passed or is unknown it falls back to def (still a usable short token, backed up by the terminal-state logic of the service layer).
func (a *Stream) CredentialTTL(roomExpiresAt time.Time, def time.Duration) time.Duration {
	if roomExpiresAt.IsZero() {
		return def
	}
	if ttl := time.Until(roomExpiresAt); ttl > def {
		return ttl
	}
	return def
}

// LookupRoom looks up an existing call (creation convergence path). A missing call is an error: the caller looks up only when the snapshot says "the room exists".
func (a *Stream) LookupRoom(ctx *apicontext.ApiContext, name string) (mediaprovider.RoomRef, error) {
	if _, err := a.client.Video().GetCall(ctx, a.cfg.CallType, name, &getstream.GetCallRequest{}); err != nil {
		return mediaprovider.RoomRef{}, wrapSDKError("stream get call "+name, err)
	}
	return mediaprovider.RoomRef{Name: name, URL: a.roomURL(name)}, nil
}

// IssueCredential signs a call token locally with HS256 and makes no outbound call.
//
// call_cids limits the token to this one call; the final admission constraint is in the grants of the call type
// (the user role is not granted join-call, so only calls inside call_cids can be entered). That must be configured in the Stream dashboard
// and the code cannot back it up. exp is always set: missing = never expires.
// room.URL must be non-empty (the service layer criterion for "room ready").
func (a *Stream) IssueCredential(_ *apicontext.ApiContext, room mediaprovider.RoomRef, userID string, ttl time.Duration) (mediaprovider.Credential, error) {
	switch {
	case room.URL == "":
		return mediaprovider.Credential{}, errors.New("stream: room url is empty")
	case room.Name == "":
		return mediaprovider.Credential{}, errors.New("stream: room name is empty")
	case userID == "":
		return mediaprovider.Credential{}, errors.New("stream: user id is empty")
	case ttl <= 0:
		return mediaprovider.Credential{}, errors.New("stream: ttl must be positive")
	}
	now := time.Now()
	token, err := a.client.CreateToken(userID,
		getstream.WithClaims(getstream.Claims{CallCIDs: []string{a.cid(room.Name)}}),
		getstream.WithExpiration(ttl))
	if err != nil {
		return mediaprovider.Credential{}, fmt.Errorf("stream: sign call token: %w", err)
	}
	return mediaprovider.Credential{
		RoomURL:   room.URL,
		Token:     token,
		ExpiresAt: now.Add(ttl),
		Provider:  mediaprovider.ProviderStream,
		Config: map[string]any{
			"apiKey":   a.cfg.APIKey,
			"callType": a.cfg.CallType,
			"callId":   room.Name,
		},
	}, nil
}

// participants fetches the in-room participants of the call. ok=false means the call does not exist or has ended (equivalent to the room being deleted).
//
// ⚠️ It calls VideoClient.QueryCallParticipants(ctx, id, type, …) directly: in SDK v7.1.1 the
// Call.QueryCallParticipants wrapper passes (callType, callID) by position to an underlying method whose parameter order is
// (id, _type), so the request goes to /call/{callID}/{callType}/participants:
// the wrapper layer has a bug and cannot be used (video.go:215 vs call.go:141).
//
// QueryCallParticipants requires a filter condition: an empty body / empty filter_conditions always gets
// 400 "at least one filter must be provided"; the only filterable fields are user_id / published_tracks,
// and the only operators are $eq / $in / $and (Stream documentation, Calls -> Querying Current Participants; observed against the real API:
// $exists / $ne / $gt / $autocomplete and the joined_at / role fields all return 400).
// There is no way to say "everyone in the room", so it takes two steps:
//  1. GetCall (no filter needed): decide whether the call exists / has ended, and take the candidate user_ids from call.session.participants;
//  2. QueryCallParticipants{user_id $in candidates}: returns only the currently connected connections (documented semantics of that endpoint),
//     and it is authoritative for user_session_id / joined_at. With no candidates (nobody ever joined / the session is gone) it returns empty directly and makes no second request.
//
// Precondition: session.participants is a superset of the people in the room in the current session (anyone missing there cannot be found by step 2 either).
func (a *Stream) participants(ctx *apicontext.ApiContext, callID string) ([]getstream.CallParticipantResponse, bool, error) {
	got, err := a.client.Video().GetCall(ctx, a.cfg.CallType, callID, &getstream.GetCallRequest{})
	if isNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, wrapSDKError("get call", err)
	}
	if ended := got.Data.Call.EndedAt; ended != nil && ended.Time != nil {
		// An ended call can still be queried, but for the domain the room no longer exists (DeleteRoom is implemented with End).
		return nil, false, nil
	}
	ids := sessionUserIDs(got.Data.Call.Session)
	if len(ids) == 0 {
		return nil, true, nil
	}
	var out []getstream.CallParticipantResponse
	for start := 0; start < len(ids); start += maxParticipantQuery {
		end := min(start+maxParticipantQuery, len(ids))
		resp, err := a.client.Video().QueryCallParticipants(ctx, callID, a.cfg.CallType,
			participantsQuery(ids[start:end]))
		if isNotFound(err) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, wrapSDKError("query call participants", err)
		}
		out = append(out, resp.Data.Participants...)
	}
	return out, true, nil
}

// maxParticipantQuery is the per-call limit of QueryCallParticipants (documented: at most 100).
// One user can have several connections, so with batches by user, up to 100 users per batch can still exceed 100 connections;
// the 1v1 / group limits of this service are far below that, so there is no pagination.
const maxParticipantQuery = 100

// participantsQuery builds the minimal valid filter that Stream accepts: {"filter_conditions":{"user_id":{"$in":[...]}}}.
func participantsQuery(userIDs []string) *getstream.QueryCallParticipantsRequest {
	in := make([]any, len(userIDs))
	for i, id := range userIDs {
		in[i] = id
	}
	return &getstream.QueryCallParticipantsRequest{
		Limit:            getstream.PtrTo(maxParticipantQuery),
		FilterConditions: &map[string]any{"user_id": map[string]any{"$in": in}},
	}
}

// sessionUserIDs takes the de-duplicated user_ids of the participants of the current session (keeping the order of first appearance).
func sessionUserIDs(s *getstream.CallSessionResponse) []string {
	if s == nil {
		return nil
	}
	seen := make(map[string]bool, len(s.Participants))
	var ids []string
	for _, p := range s.Participants {
		if id := p.User.ID; id != "" && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	return ids
}

// Snapshot fetches the in-room snapshot: a call that does not exist or has ended -> RoomExists=false.
// The session id is the user_session_id (the same value as participant.user_session_id of the webhook).
func (a *Stream) Snapshot(ctx *apicontext.ApiContext, room mediaprovider.RoomRef) (mediaprovider.Presence, error) {
	ps, exists, err := a.participants(ctx, room.Name)
	if err != nil {
		return mediaprovider.Presence{}, fmt.Errorf("stream query participants: %w", err)
	}
	now := time.Now()
	if !exists {
		return mediaprovider.Presence{RoomExists: false, TakenAt: now}, nil
	}
	p := mediaprovider.Presence{RoomExists: true, TakenAt: now}
	for _, x := range ps {
		var joined time.Time
		if x.JoinedAt.Time != nil {
			joined = *x.JoinedAt.Time
		}
		p.Participants = append(p.Participants, mediaprovider.Participant{
			UserID:   x.User.ID,
			Session:  mediaprovider.SessionID(x.UserSessionID),
			JoinedAt: joined,
		})
	}
	return p, nil
}

// DeleteRoom implements "end and disconnect everyone" with End (Delete alone does not disconnect people in the room).
// Clients leave automatically on call.ended; re-entry is prevented because the call type does not grant join-ended-call.
// 404 counts as already deleted; on any other failure it queries once more: an already ended call (the last End took effect but the response was lost) also counts as success,
// otherwise the room deletion task would back off and retry forever on an ended call.
func (a *Stream) DeleteRoom(ctx *apicontext.ApiContext, room mediaprovider.RoomRef) error {
	_, err := a.client.Video().EndCall(ctx, a.cfg.CallType, room.Name, &getstream.EndCallRequest{})
	if err == nil || isNotFound(err) {
		return nil
	}
	got, gerr := a.client.Video().GetCall(ctx, a.cfg.CallType, room.Name, &getstream.GetCallRequest{})
	if isNotFound(gerr) {
		return nil
	}
	if gerr == nil {
		if ended := got.Data.Call.EndedAt; ended != nil && ended.Time != nil {
			return nil
		}
	}
	return wrapSDKError("stream end call", err)
}

// Eject removes one media connection.
//
// ⚠️ Approximate implementation: Stream can only kick **by user** (KickUser) and has no kick by session. Here the
// snapshot first maps the session back to a user, then KickUser{block:true}: all connections of the same identity are kicked,
// and after being blocked they cannot re-enter this call. The service layer Ejects only for "late after terminal state / unauthorized join", and in these two
// cases blocking is exactly what is wanted; if it is ever used for session replacement it must become block=false.
// The SDKs on both platforms do not leave automatically on kicked, so the native engine must listen for call.kicked_user / call.blocked_user and leave by itself.
// If the session is no longer in the snapshot (already left) or the call does not exist, it is treated as success (same as 404).
func (a *Stream) Eject(ctx *apicontext.ApiContext, room mediaprovider.RoomRef, session mediaprovider.SessionID) error {
	ps, exists, err := a.participants(ctx, room.Name)
	if err != nil {
		return fmt.Errorf("stream eject lookup: %w", err)
	}
	if !exists {
		return nil
	}
	userID := ""
	for _, x := range ps {
		if mediaprovider.SessionID(x.UserSessionID) == session {
			userID = x.User.ID
			break
		}
	}
	if userID == "" {
		return nil
	}
	_, err = a.client.Video().KickUser(ctx, a.cfg.CallType, room.Name, &getstream.KickUserRequest{
		UserID:     userID,
		Block:      getstream.PtrTo(true),
		KickedByID: getstream.PtrTo(a.cfg.SystemUserID),
	})
	if err != nil && !isNotFound(err) {
		return wrapSDKError("stream kick user", err)
	}
	return nil
}

var (
	_ mediaprovider.Adapter             = (*Stream)(nil)
	_ mediaprovider.Provisioner         = (*Stream)(nil)
	_ mediaprovider.CredentialTTLPolicy = (*Stream)(nil)
)
