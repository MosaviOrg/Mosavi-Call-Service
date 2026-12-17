package stream

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
)

// Time fields use integer nanoseconds: the SDK Timestamp accepts only this form (REST format), and strings fail to parse.
//
// This file uses httptest to pin down the **request construction** (method / path / body) and **response parsing** between the adapter and
// the Stream REST API (through getstream-go v7.1.1).
//
// ⚠️ The sample payloads are built from the SDK type definitions, not captured from real traffic: they guarantee that "SDK-shaped responses are parsed correctly",
// but not that "what Stream really returns has this shape" nor the error codes (for example whether a missing call returns 404).
// The latter has to be verified against a real key.

const (
	testKey    = "test-api-key"
	testSecret = "test-api-secret"
	testType   = "my_call"
	callID     = "6f2c5b1e-0000-4000-8000-000000000001"
	userA      = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	userB      = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

type recorded struct {
	Method, Path string
	Body         map[string]any
}

// fakeStream returns a preset response by "method + path" and records every request.
type fakeStream struct {
	mu     sync.Mutex
	reqs   []recorded
	routes map[string]func() (int, string)
}

func (f *fakeStream) handler(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	var body map[string]any
	_ = json.Unmarshal(b, &body)
	f.mu.Lock()
	f.reqs = append(f.reqs, recorded{Method: r.Method, Path: r.URL.Path, Body: body})
	route := f.routes[r.Method+" "+r.URL.Path]
	f.mu.Unlock()
	if r.URL.Query().Get("api_key") != testKey {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"code":5,"message":"bad api_key","StatusCode":401}`))
		return
	}
	if route == nil {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"code":16,"message":"Can't find call","StatusCode":404}`))
		return
	}
	code, resp := route()
	w.WriteHeader(code)
	_, _ = w.Write([]byte(resp))
}

func (f *fakeStream) paths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, r := range f.reqs {
		out = append(out, r.Method+" "+r.Path)
	}
	return out
}

func newTestStream(t *testing.T, routes map[string]func() (int, string)) (*Stream, *fakeStream) {
	t.Helper()
	f := &fakeStream{routes: routes}
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	t.Cleanup(srv.Close)
	a, err := New(Config{APIKey: testKey, APISecret: testSecret, CallType: testType,
		SystemUserID: "callsvc-system", APIBase: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	return a, f
}

func ok(body string) func() (int, string) { return func() (int, string) { return 200, body } }

const callPath = "/api/v2/video/call/" + testType + "/" + callID

func TestNewFailFast(t *testing.T) {
	full := Config{APIKey: "k", APISecret: "s", CallType: "t", SystemUserID: "u"}
	for _, mut := range []func(*Config){
		func(c *Config) { c.APIKey = "" }, func(c *Config) { c.APISecret = " " },
		func(c *Config) { c.CallType = "" }, func(c *Config) { c.SystemUserID = "" },
	} {
		c := full
		mut(&c)
		if _, err := New(c); err == nil {
			t.Errorf("missing field must fail fast: %+v", c)
		}
	}
	if _, err := New(full); err != nil {
		t.Fatalf("full config: %v", err)
	}
}

// CreateRoom: GetOrCreate, ring / notify explicitly false, created_by_id = system user, limits taken from spec.
func TestCreateRoomRequest(t *testing.T) {
	a, f := newTestStream(t, map[string]func() (int, string){
		"POST " + callPath: ok(`{"created":true,"call":{"id":"` + callID + `","type":"` + testType + `"}}`),
	})
	ref, err := a.CreateRoom(apicontext.New(), mediaprovider.RoomSpec{
		Name: callID, MaxParticipants: 2, ExpiresAt: time.Now().Add(2 * time.Hour), UniqueUserIDs: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if ref.Name != callID || ref.URL != "stream://"+testType+"/"+callID {
		t.Fatalf("room ref = %+v", ref)
	}
	body := f.reqs[0].Body
	if body["ring"] != false || body["notify"] != false {
		t.Fatalf("ring/notify must be explicit false: %v", body)
	}
	data := body["data"].(map[string]any)
	if data["created_by_id"] != "callsvc-system" {
		t.Fatalf("created_by_id = %v", data["created_by_id"])
	}
	limits := data["settings_override"].(map[string]any)["limits"].(map[string]any)
	if limits["max_participants"] != float64(2) {
		t.Fatalf("max_participants = %v", limits["max_participants"])
	}
	if d := limits["max_duration_seconds"].(float64); d < 7100 || d > 7200 {
		t.Fatalf("max_duration_seconds = %v, want ~7200", d)
	}
}

func TestCreateRoomErrorPropagates(t *testing.T) {
	a, _ := newTestStream(t, map[string]func() (int, string){
		"POST " + callPath: func() (int, string) { return 500, `{"code":-1,"message":"boom","StatusCode":500}` },
	})
	if _, err := a.CreateRoom(apicontext.New(), mediaprovider.RoomSpec{Name: callID}); err == nil {
		t.Fatal("5xx must be an error")
	}
}

func TestLookupRoom(t *testing.T) {
	a, _ := newTestStream(t, map[string]func() (int, string){
		"GET " + callPath: ok(`{"call":{"id":"` + callID + `"}}`),
	})
	ref, err := a.LookupRoom(apicontext.New(), callID)
	if err != nil || ref.URL != "stream://"+testType+"/"+callID {
		t.Fatalf("lookup = %+v, %v", ref, err)
	}
	if _, err := a.LookupRoom(apicontext.New(), "other"); err == nil {
		t.Fatal("missing call must be an error")
	}
}

// IssueCredential: signed locally with zero outbound calls; the token always carries user_id / call_cids / exp, and the signature can be re-checked with the secret.
func TestIssueCredentialSignsLocally(t *testing.T) {
	a, f := newTestStream(t, nil)
	room := mediaprovider.RoomRef{Name: callID, URL: "stream://" + testType + "/" + callID}
	cred, err := a.IssueCredential(apicontext.New(), room, userA, 60*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(f.paths()); n != 0 {
		t.Fatalf("IssueCredential must not call out, got %v", f.paths())
	}
	if cred.Provider != mediaprovider.ProviderStream || cred.RoomURL != room.URL {
		t.Fatalf("cred = %+v", cred)
	}
	if cred.Config["apiKey"] != testKey || cred.Config["callType"] != testType || cred.Config["callId"] != callID {
		t.Fatalf("mediaConfig = %v", cred.Config)
	}
	for _, v := range cred.Config {
		if s, _ := v.(string); s == testSecret {
			t.Fatal("mediaConfig must never carry the api secret")
		}
	}
	parts := strings.Split(cred.Token, ".")
	if len(parts) != 3 {
		t.Fatalf("not a JWT: %q", cred.Token)
	}
	raw, _ := base64.RawURLEncoding.DecodeString(parts[1])
	var claims map[string]any
	if err := json.Unmarshal(raw, &claims); err != nil {
		t.Fatal(err)
	}
	if claims["user_id"] != userA {
		t.Fatalf("user_id = %v", claims["user_id"])
	}
	cids, _ := claims["call_cids"].([]any)
	if len(cids) != 1 || cids[0] != testType+":"+callID {
		t.Fatalf("call_cids = %v", claims["call_cids"])
	}
	exp, _ := claims["exp"].(float64)
	iat, _ := claims["iat"].(float64)
	if exp-iat != 60 {
		t.Fatalf("exp-iat = %v, want 60", exp-iat)
	}
	if !verifyHS256(parts, testSecret) {
		t.Fatal("token signature does not verify with api secret")
	}
}

func TestIssueCredentialFailFast(t *testing.T) {
	a, _ := newTestStream(t, nil)
	room := mediaprovider.RoomRef{Name: callID, URL: "stream://x/y"}
	for name, call := range map[string]func() error{
		"empty url": func() error {
			_, err := a.IssueCredential(apicontext.New(), mediaprovider.RoomRef{Name: callID}, userA, time.Minute)
			return err
		},
		"empty user": func() error { _, err := a.IssueCredential(apicontext.New(), room, "", time.Minute); return err },
		"zero ttl":   func() error { _, err := a.IssueCredential(apicontext.New(), room, userA, 0); return err },
	} {
		if call() == nil {
			t.Errorf("%s must be rejected", name)
		}
	}
}

const participantsBody = `{"participants":[
	{"user":{"id":"` + userA + `"},"user_session_id":"sess-a","role":"user","joined_at":1791194400000000000},
	{"user":{"id":"` + userB + `"},"user_session_id":"sess-b","role":"user","joined_at":1791194405000000000}
],"call":{"id":"` + callID + `"}}`

// getCallInSession is the GetCall response: in the current session userA (two connections) and userB are in the room.
const getCallInSession = `{"call":{"id":"` + callID + `","session":{"id":"s1","participants":[
	{"user":{"id":"` + userA + `"},"user_session_id":"sess-a","role":"user","joined_at":1791194400000000000},
	{"user":{"id":"` + userA + `"},"user_session_id":"sess-a2","role":"user","joined_at":1791194401000000000},
	{"user":{"id":"` + userB + `"},"user_session_id":"sess-b","role":"user","joined_at":1791194405000000000}
]}}}`

// snapshotRoutes: GetCall for the candidates + the participants query.
func snapshotRoutes() map[string]func() (int, string) {
	return map[string]func() (int, string){
		"GET " + callPath:                    ok(getCallInSession),
		"POST " + callPath + "/participants": ok(participantsBody),
	}
}

// Snapshot: GetCall first to get the candidate users, then /call/{type}/{id}/participants
// (pins the bypass of the parameter-order bug in the SDK Call wrapper layer).
func TestSnapshotParsesParticipants(t *testing.T) {
	a, f := newTestStream(t, snapshotRoutes())
	p, err := a.Snapshot(apicontext.New(), mediaprovider.RoomRef{Name: callID})
	if err != nil {
		t.Fatal(err)
	}
	if got := f.paths(); len(got) != 2 || got[0] != "GET "+callPath || got[1] != "POST "+callPath+"/participants" {
		t.Fatalf("request = %v", got)
	}
	if !p.RoomExists || len(p.Participants) != 2 {
		t.Fatalf("presence = %+v", p)
	}
	if p.Participants[0].UserID != userA || p.Participants[0].Session != "sess-a" ||
		!p.Participants[0].JoinedAt.Equal(time.Date(2026, 10, 5, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("participant[0] = %+v", p.Participants[0])
	}
	if !p.Has(userB) || !p.HasSession("sess-b") {
		t.Fatal("Has / HasSession must see parsed participants")
	}
}

func TestSnapshotMissingOrEndedMeansRoomGone(t *testing.T) {
	a, _ := newTestStream(t, nil)
	p, err := a.Snapshot(apicontext.New(), mediaprovider.RoomRef{Name: callID})
	if err != nil || p.RoomExists {
		t.Fatalf("404 must be RoomExists=false: %+v %v", p, err)
	}
	a, _ = newTestStream(t, map[string]func() (int, string){
		"GET " + callPath: ok(`{"call":{"id":"` + callID + `","ended_at":1791195000000000000}}`),
	})
	p, err = a.Snapshot(apicontext.New(), mediaprovider.RoomRef{Name: callID})
	if err != nil || p.RoomExists {
		t.Fatalf("ended call must be RoomExists=false: %+v %v", p, err)
	}
}

func TestSnapshotServerErrorIsError(t *testing.T) {
	a, _ := newTestStream(t, map[string]func() (int, string){
		"GET " + callPath:                    ok(getCallInSession),
		"POST " + callPath + "/participants": func() (int, string) { return 500, `{"code":-1,"message":"x","StatusCode":500}` },
	})
	if _, err := a.Snapshot(apicontext.New(), mediaprovider.RoomRef{Name: callID}); err == nil {
		t.Fatal("5xx must be an error (not RoomExists=false)")
	}
	a, _ = newTestStream(t, map[string]func() (int, string){
		"GET " + callPath: func() (int, string) { return 500, `{"code":-1,"message":"x","StatusCode":500}` },
	})
	if _, err := a.Snapshot(apicontext.New(), mediaprovider.RoomRef{Name: callID}); err == nil {
		t.Fatal("GetCall 5xx must be an error (not RoomExists=false)")
	}
}

// The body of QueryCallParticipants must carry a non-empty filter: an empty body / empty filter_conditions always returns 400 on Stream
// "at least one filter must be provided" (observed against the real API); the only usable fields are user_id / published_tracks
// with $eq / $in / $and. The exact body is pinned: {"filter_conditions":{"user_id":{"$in":[de-duplicated candidates]}}}, with limit in the query.
func TestSnapshotParticipantsRequestBody(t *testing.T) {
	a, f := newTestStream(t, snapshotRoutes())
	if _, err := a.Snapshot(apicontext.New(), mediaprovider.RoomRef{Name: callID}); err != nil {
		t.Fatal(err)
	}
	var q *recorded
	for i := range f.reqs {
		if f.reqs[i].Path == callPath+"/participants" {
			q = &f.reqs[i]
		}
	}
	if q == nil {
		t.Fatalf("no participants query: %v", f.paths())
	}
	got, _ := json.Marshal(q.Body)
	want := `{"filter_conditions":{"user_id":{"$in":["` + userA + `","` + userB + `"]}}}`
	if string(got) != want {
		t.Fatalf("participants body\n got  %s\n want %s", got, want)
	}
}

// No session / nobody in the session: the room exists but is empty, and no participants query is sent (an empty $in is also rejected by Stream).
func TestSnapshotEmptySessionSkipsQuery(t *testing.T) {
	for _, body := range []string{
		`{"call":{"id":"` + callID + `"}}`,
		`{"call":{"id":"` + callID + `","session":{"id":"s1","participants":[]}}}`,
	} {
		a, f := newTestStream(t, map[string]func() (int, string){"GET " + callPath: ok(body)})
		p, err := a.Snapshot(apicontext.New(), mediaprovider.RoomRef{Name: callID})
		if err != nil || !p.RoomExists || len(p.Participants) != 0 {
			t.Fatalf("empty session must be RoomExists=true, no participants: %+v %v", p, err)
		}
		if got := f.paths(); len(got) != 1 || got[0] != "GET "+callPath {
			t.Fatalf("empty session must not query participants: %v", got)
		}
	}
}

func TestDeleteRoomEndsCall(t *testing.T) {
	a, f := newTestStream(t, map[string]func() (int, string){
		"POST " + callPath + "/mark_ended": ok(`{}`),
	})
	if err := a.DeleteRoom(apicontext.New(), mediaprovider.RoomRef{Name: callID}); err != nil {
		t.Fatal(err)
	}
	if got := f.paths(); got[0] != "POST "+callPath+"/mark_ended" {
		t.Fatalf("request = %v", got)
	}
	// 404 counts as already deleted.
	a, _ = newTestStream(t, nil)
	if err := a.DeleteRoom(apicontext.New(), mediaprovider.RoomRef{Name: callID}); err != nil {
		t.Fatalf("404 must be success: %v", err)
	}
}

// End fails but the call has in fact ended (the last End took effect and the response was lost) -> success, otherwise the room deletion task would retry forever.
func TestDeleteRoomAlreadyEndedIsSuccess(t *testing.T) {
	a, _ := newTestStream(t, map[string]func() (int, string){
		"POST " + callPath + "/mark_ended": func() (int, string) { return 400, `{"code":4,"message":"call already ended","StatusCode":400}` },
		"GET " + callPath:                  ok(`{"call":{"id":"` + callID + `","ended_at":1791195000000000000}}`),
	})
	if err := a.DeleteRoom(apicontext.New(), mediaprovider.RoomRef{Name: callID}); err != nil {
		t.Fatalf("already-ended must be success: %v", err)
	}
	a, _ = newTestStream(t, map[string]func() (int, string){
		"POST " + callPath + "/mark_ended": func() (int, string) { return 500, `{"code":-1,"message":"x","StatusCode":500}` },
		"GET " + callPath:                  ok(`{"call":{"id":"` + callID + `"}}`),
	})
	if err := a.DeleteRoom(apicontext.New(), mediaprovider.RoomRef{Name: callID}); err == nil {
		t.Fatal("not ended + end failed must be an error")
	}
}

// Eject: after the session -> user mapping, KickUser{block:true}; session not in the snapshot -> success and no kick.
func TestEjectKicksUserOfSession(t *testing.T) {
	routes := snapshotRoutes()
	routes["POST "+callPath+"/kick"] = ok(`{}`)
	a, f := newTestStream(t, routes)
	if err := a.Eject(apicontext.New(), mediaprovider.RoomRef{Name: callID}, "sess-b"); err != nil {
		t.Fatal(err)
	}
	var kick *recorded
	for i := range f.reqs {
		if f.reqs[i].Path == callPath+"/kick" {
			kick = &f.reqs[i]
		}
	}
	if kick == nil || kick.Body["user_id"] != userB || kick.Body["block"] != true {
		t.Fatalf("kick request = %+v", kick)
	}

	a, f = newTestStream(t, snapshotRoutes())
	if err := a.Eject(apicontext.New(), mediaprovider.RoomRef{Name: callID}, "sess-gone"); err != nil {
		t.Fatal(err)
	}
	if got := f.paths(); len(got) != 2 {
		t.Fatalf("unknown session must not kick anyone: %v", got)
	}
}

// CreateRoom pre-registers Stream users for spec.Members: POST /users, with user objects that **contain only the id** (no PII);
// concurrent with creating the call: for two requests of 150ms each the total time should be close to 150ms, not 300ms.
func TestCreateRoomUpsertsMembersConcurrently(t *testing.T) {
	const lat = 150 * time.Millisecond
	slow := func(body string) func() (int, string) {
		return func() (int, string) { time.Sleep(lat); return 200, body }
	}
	a, f := newTestStream(t, map[string]func() (int, string){
		"POST " + callPath:   slow(`{"created":true,"call":{"id":"` + callID + `","type":"` + testType + `"}}`),
		"POST /api/v2/users": slow(`{"users":{}}`),
	})
	start := time.Now()
	if _, err := a.CreateRoom(apicontext.New(), mediaprovider.RoomSpec{
		Name: callID, MaxParticipants: 2, Members: []string{userA, userB},
	}); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	var upsert *recorded
	f.mu.Lock()
	for i := range f.reqs {
		if f.reqs[i].Method == "POST" && f.reqs[i].Path == "/api/v2/users" {
			upsert = &f.reqs[i]
		}
	}
	f.mu.Unlock()
	if upsert == nil {
		t.Fatalf("members must be upserted, requests = %v", f.paths())
	}
	users, _ := upsert.Body["users"].(map[string]any)
	if len(users) != 2 {
		t.Fatalf("users = %v", upsert.Body)
	}
	for _, id := range []string{userA, userB} {
		u, _ := users[id].(map[string]any)
		if len(u) != 1 || u["id"] != id {
			t.Fatalf("user object must carry only the id, got %v", u)
		}
	}
	if elapsed >= 2*lat {
		t.Fatalf("upsert must run concurrently with get-or-create: %v (latency %v)", elapsed, lat)
	}
}

// A failed registration does not fail the room creation (the client connectUser also creates the user; pre-registration only narrows the window).
func TestCreateRoomUpsertFailureIsNotFatal(t *testing.T) {
	a, _ := newTestStream(t, map[string]func() (int, string){
		"POST " + callPath:   ok(`{"created":true,"call":{"id":"` + callID + `"}}`),
		"POST /api/v2/users": func() (int, string) { return 500, `{"code":-1,"message":"boom","StatusCode":500}` },
	})
	if _, err := a.CreateRoom(apicontext.New(), mediaprovider.RoomSpec{Name: callID, Members: []string{userA}}); err != nil {
		t.Fatalf("upsert failure must not fail CreateRoom: %v", err)
	}
}

// Provision (mid-call group invitation) also registers only the id.
func TestProvisionUpsertsInvitees(t *testing.T) {
	a, f := newTestStream(t, map[string]func() (int, string){
		"POST /api/v2/users": ok(`{"users":{}}`),
	})
	if err := a.Provision(apicontext.New(), mediaprovider.RoomRef{Name: callID}, true, []string{userB, ""}); err != nil {
		t.Fatal(err)
	}
	if p := f.paths(); len(p) != 1 || p[0] != "POST /api/v2/users" {
		t.Fatalf("requests = %v", p)
	}
	users, _ := f.reqs[0].Body["users"].(map[string]any)
	if len(users) != 1 || users[userB] == nil {
		t.Fatalf("users = %v", f.reqs[0].Body)
	}
}

// The call token is signed up to the room lifetime (not 60s): a reconnect after the first minute of the call still needs it.
// When the room deadline is unknown / has passed it falls back to the domain default.
func TestCredentialTTLCoversRoomLifetime(t *testing.T) {
	a, _ := newTestStream(t, nil)
	def := 60 * time.Second
	roomExp := time.Now().Add(2 * time.Hour)
	ttl := a.CredentialTTL(roomExp, def)
	if ttl < 2*time.Hour-time.Minute || ttl > 2*time.Hour {
		t.Fatalf("ttl = %v, want ≈ until room expiry", ttl)
	}
	if got := a.CredentialTTL(time.Time{}, def); got != def {
		t.Fatalf("unknown room expiry: ttl = %v, want default", got)
	}
	if got := a.CredentialTTL(time.Now().Add(-time.Minute), def); got != def {
		t.Fatalf("expired room: ttl = %v, want default", got)
	}

	cred, err := a.IssueCredential(apicontext.New(),
		mediaprovider.RoomRef{Name: callID, URL: "stream://" + testType + "/" + callID}, userA, ttl)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := base64.RawURLEncoding.DecodeString(strings.Split(cred.Token, ".")[1])
	var claims map[string]any
	_ = json.Unmarshal(raw, &claims)
	exp, _ := claims["exp"].(float64)
	if d := int64(exp) - roomExp.Unix(); d < -60 || d > 1 {
		t.Fatalf("token exp %v must track room expiry %v", int64(exp), roomExp.Unix())
	}
	if cids, _ := claims["call_cids"].([]any); len(cids) != 1 {
		t.Fatalf("long-lived token must stay scoped to this call: %v", claims["call_cids"])
	}
}
