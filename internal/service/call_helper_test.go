package service

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// ---------- temporary Postgres (the real conditional update is the core of correctness, so no in-memory fake database) ----------

var (
	pgOnce    sync.Once
	pgHost    string
	pgPort    uint
	pgDir     string // temporary data directory; the database is stopped and the directory deleted when TestMain exits
	pgErr     error
	pgMissing bool // initdb/pg_ctl is not on the machine: only then is Skip allowed
)

// TestMain cleanup: stop the temporary Postgres and delete the directory.
//
// Without this step, the postgres started by pg_ctl is a daemon and stays alive after go test exits:
// every test run would leak one instance and one SysV shared memory segment, and once the system limit (SHMMNI on macOS)
// is exhausted initdb reports "could not create shared memory segment" and **all tests silently Skip**,
// while go test still prints ok for a package where everything was skipped, so a "green" run would be mostly idle.
func TestMain(m *testing.M) {
	code := m.Run()
	if pgDir != "" {
		if pgctl := pgBin("pg_ctl"); pgctl != "" {
			_ = exec.Command(pgctl, "-D", pgDir, "stop", "-m", "fast").Run()
		}
		_ = os.RemoveAll(pgDir)
	}
	os.Exit(code)
}

// testEnv builds the test-time DB configuration: CALLSVC_TEST_DB_* first,
// otherwise a temporary Postgres is started automatically.
func testEnv(t *testing.T) config.Env {
	t.Helper()
	cfg := config.Env{}
	cfg.Sql = config.DB{Host: "127.0.0.1", User: "postgres", Database: "postgres",
		Port: 5432, SSLMode: "disable", Timezone: "UTC"}
	if h := os.Getenv("CALLSVC_TEST_DB_HOST"); h != "" {
		cfg.Sql.Host = h
		if v := os.Getenv("CALLSVC_TEST_DB_PORT"); v != "" {
			if p, err := strconv.ParseUint(v, 10, 32); err == nil {
				cfg.Sql.Port = uint(p)
			}
		}
		if v := os.Getenv("CALLSVC_TEST_DB_USER"); v != "" {
			cfg.Sql.User = v
		}
		if v := os.Getenv("CALLSVC_TEST_DB_PASSWORD"); v != "" {
			cfg.Sql.Password = v
		}
		if v := os.Getenv("CALLSVC_TEST_DB_DATABASE"); v != "" {
			cfg.Sql.Database = v
		}
		return cfg
	}
	pgOnce.Do(startTempPostgres)
	if pgErr != nil {
		if pgMissing {
			t.Skipf("temp postgres unavailable: %v", pgErr)
		}
		// Having initdb but failing to start is an environment fault (port / shared memory / permissions) and must be red, not silently skipped:
		// a silent Skip makes go test print ok for the whole package and disguises "not tested" as "passed".
		t.Fatalf("temp postgres failed to start (not skipping — this hides real failures): %v", pgErr)
	}
	cfg.Sql.Host, cfg.Sql.Port = pgHost, pgPort
	return cfg
}

func pgBin(name string) string {
	if p, err := exec.LookPath(name); err == nil {
		return p
	}
	for _, prefix := range []string{"/opt/homebrew/opt/postgresql@15/bin", "/opt/homebrew/opt/postgresql@16/bin", "/usr/lib/postgresql/15/bin"} {
		p := filepath.Join(prefix, name)
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

func startTempPostgres() {
	initdb, pgctl := pgBin("initdb"), pgBin("pg_ctl")
	if initdb == "" || pgctl == "" {
		pgMissing = true
		pgErr = fmt.Errorf("initdb/pg_ctl not found")
		return
	}
	dir, err := os.MkdirTemp("", "callsvc-pg-*")
	if err != nil {
		pgErr = err
		return
	}
	pgDir = dir
	if out, err := exec.Command(initdb, "-D", dir, "-U", "postgres", "-A", "trust").CombinedOutput(); err != nil {
		pgErr = fmt.Errorf("initdb: %v: %s", err, out)
		return
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		pgErr = err
		return
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	opts := fmt.Sprintf("-p %d -c unix_socket_directories='' -c listen_addresses=127.0.0.1 -c fsync=off", port)
	if out, err := exec.Command(pgctl, "-D", dir, "-o", opts, "-l", filepath.Join(dir, "log"), "start").CombinedOutput(); err != nil {
		pgErr = fmt.Errorf("pg_ctl start: %v: %s", err, out)
		return
	}
	pgHost, pgPort = "127.0.0.1", uint(port)
}

// ---------- test wiring ----------

type fakeProvider struct {
	mu       sync.Mutex
	rooms    map[string]bool
	presence map[string]mediaprovider.Presence
	ejected  []string
	deleted  []string
	failNext bool
	// failAfterCreate simulates the provider having created the room but the response being lost before it returns to the service.
	failAfterCreate bool
	issued          int
	// roomExp records the exp of each room; rewrites records how many times it was rewritten after room creation (should always be 0).
	roomExp  map[string]time.Time
	rewrites map[string]int
	// specs records the input of every CreateRoom; credProvider / credConfig simulate the additional credential fields of the provider.
	specs        []mediaprovider.RoomSpec
	credProvider string
	credConfig   map[string]any
	// snapErr non-nil: every Snapshot / LookupRoom fails (simulating a provider that stays unavailable).
	// snapDelay + slowRooms: add latency only to the Snapshot of these rooms (without slowing down calls left in the database by other tests).
	// snapCalls records the number of Snapshot calls (whether the delayed verification of a hint makes an outbound call).
	snapErr   error
	snapDelay time.Duration
	slowRooms map[string]bool
	snapCalls int
}

func newFakeProvider() *fakeProvider {
	return &fakeProvider{rooms: map[string]bool{}, presence: map[string]mediaprovider.Presence{}, roomExp: map[string]time.Time{},
		rewrites: map[string]int{}, slowRooms: map[string]bool{}}
}

func (f *fakeProvider) snapshotCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snapCalls
}

func (f *fakeProvider) CreateRoom(_ *apicontext.ApiContext, spec mediaprovider.RoomSpec) (mediaprovider.RoomRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNext {
		f.failNext = false
		return mediaprovider.RoomRef{}, fmt.Errorf("provider down")
	}
	f.rooms[spec.Name] = true
	f.specs = append(f.specs, spec)
	if f.failAfterCreate {
		f.failAfterCreate = false
		return mediaprovider.RoomRef{}, fmt.Errorf("provider response lost")
	}
	f.roomExp[spec.Name] = spec.ExpiresAt
	return mediaprovider.RoomRef{Name: spec.Name, URL: fakeRoomURL(spec.Name)}, nil
}

// SetRoomExpiry is a sentinel and is not on the Adapter port: the room exp must not be rewritten after room creation (by design).
// If any code adds it back to the port and calls it, the rewrites counter makes TestDMRoomExpiryIsFixedAtCreation fail.
func (f *fakeProvider) SetRoomExpiry(_ *apicontext.ApiContext, room mediaprovider.RoomRef, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rewrites[room.Name]++
	f.roomExp[room.Name] = at
	return nil
}

func (f *fakeProvider) expiryOf(name string) time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.roomExp[name]
}

func (f *fakeProvider) expiryRewrites(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rewrites[name]
}

// fakeRoomURL simulates "issued by the provider": only CreateRoom / LookupRoom can give a URL,
// and if the service layer cannot get one it must ask for it itself, and if it still cannot it must not issue credentials.
func fakeRoomURL(name string) string { return "https://media.test/" + name }

func (f *fakeProvider) LookupRoom(_ *apicontext.ApiContext, name string) (mediaprovider.RoomRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.snapErr != nil {
		return mediaprovider.RoomRef{}, f.snapErr
	}
	if !f.rooms[name] {
		return mediaprovider.RoomRef{}, fmt.Errorf("room %s not found", name)
	}
	return mediaprovider.RoomRef{Name: name, URL: fakeRoomURL(name)}, nil
}

func (f *fakeProvider) IssueCredential(_ *apicontext.ApiContext, room mediaprovider.RoomRef, userID string, ttl time.Duration) (mediaprovider.Credential, error) {
	// The same constraint as the real adapter: a credential with an empty URL cannot enter a room and must not be issued.
	// This assertion is the point of this fake: any service-layer path that forgets to carry room_url is exposed here.
	if room.URL == "" {
		return mediaprovider.Credential{}, fmt.Errorf("room url is empty for %s", room.Name)
	}
	f.mu.Lock()
	f.issued++
	n := f.issued
	provider, cfg := f.credProvider, f.credConfig
	f.mu.Unlock()
	return mediaprovider.Credential{
		RoomURL:   room.URL,
		Token:     fmt.Sprintf("tok-%s-%s-%d", room.Name, userID[:8], n),
		ExpiresAt: time.Now().Add(ttl),
		Provider:  provider,
		Config:    cfg,
	}, nil
}

func (f *fakeProvider) Snapshot(_ *apicontext.ApiContext, room mediaprovider.RoomRef) (mediaprovider.Presence, error) {
	f.mu.Lock()
	f.snapCalls++
	delay := time.Duration(0)
	if f.slowRooms[room.Name] {
		delay = f.snapDelay
	}
	f.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.snapErr != nil {
		return mediaprovider.Presence{}, f.snapErr
	}
	if p, ok := f.presence[room.Name]; ok {
		p.TakenAt = time.Now()
		return p, nil
	}
	return mediaprovider.Presence{RoomExists: f.rooms[room.Name], TakenAt: time.Now()}, nil
}

func (f *fakeProvider) DeleteRoom(_ *apicontext.ApiContext, room mediaprovider.RoomRef) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.rooms, room.Name)
	f.deleted = append(f.deleted, room.Name)
	return nil
}

func (f *fakeProvider) Eject(_ *apicontext.ApiContext, room mediaprovider.RoomRef, session mediaprovider.SessionID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ejected = append(f.ejected, room.Name+"/"+string(session))
	return nil
}

type fakeConv struct {
	members map[string][]string // groupID → members
}

func (f fakeConv) IsGroupMember(_ *apicontext.ApiContext, groupID, user string) (bool, error) {
	for _, m := range f.members[groupID] {
		if m == user {
			return true, nil
		}
	}
	return false, nil
}

func (f fakeConv) GroupMembers(_ *apicontext.ApiContext, groupID string) ([]string, error) {
	return f.members[groupID], nil
}

func (f fakeConv) GroupsOf(_ *apicontext.ApiContext, user string) ([]string, error) {
	var out []string
	for g, ms := range f.members {
		for _, m := range ms {
			if m == user {
				out = append(out, g)
			}
		}
	}
	return out, nil
}

type captureSink struct {
	mu    sync.Mutex
	items []Delivery
}

func (c *captureSink) Deliver(_ *apicontext.ApiContext, d Delivery) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items = append(c.items, d)
}

func (c *captureSink) byCmd(cmd string) []Delivery {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []Delivery
	for _, d := range c.items {
		if d.Event.Cmd == cmd {
			out = append(out, d)
		}
	}
	return out
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = f.t.Add(d)
}

type fixture struct {
	svc   *Service
	db    *infra.CallClient
	prov  *fakeProvider
	sink  *captureSink
	clock *fakeClock
	conv  fakeConv
}

func newFixture(t *testing.T, members map[string][]string) *fixture {
	t.Helper()
	db, err := infra.NewCallClient(testEnv(t)) // the ent auto-migration completes at construction
	if err != nil {
		t.Fatalf("open call client: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	prov := newFakeProvider()
	sink := &captureSink{}
	clock := &fakeClock{t: time.Now()}
	conv := fakeConv{members: members}
	svc := New(Options{
		Repos: Repos{
			Call: repo.NewCall(db), Slot: repo.NewCallActiveSlot(db),
			Transition: repo.NewCallStateTransition(db), Session: repo.NewCallSession(db),
			Invite:  repo.NewCallInvite(db),
			Webhook: repo.NewCallWebhookEvent(db), RoomDelete: repo.NewCallRoomDeleteTask(db),
			NostrTask: repo.NewCallNostrPublishTask(db),
		},
		Provider: prov, Events: sink, Conversation: conv,
		Nostr: nopNostr{}, GroupMax: 4, Now: clock.Now,
	})
	return &fixture{svc: svc, db: db, prov: prov, sink: sink, clock: clock, conv: conv}
}

type nopNostr struct{}

func (nopNostr) PublishCallRecord(*apicontext.ApiContext, *call.Call, call.RecordKind, int64, []string) error {
	return nil
}

func randHex(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func (f *fixture) call(t *testing.T, callID string) *call.Call {
	t.Helper()
	c, err := f.svc.CallRepo.Get(apicontext.New(), nil, callID)
	if err != nil {
		t.Fatalf("get call %s: %v", callID, err)
	}
	return c
}

// joinedFact synthesizes a participant.joined fact and applies it.
func (f *fixture) joinedFact(t *testing.T, callID, user, session string) {
	t.Helper()
	if retry := f.svc.ApplyFact(apicontext.New(), &mediaprovider.Fact{
		Kind: mediaprovider.FactParticipantJoined, Room: mediaprovider.RoomRef{Name: callID},
		UserID: user, Session: mediaprovider.SessionID(session), OccurredAt: f.clock.Now(),
		ProviderEventID: "evt-" + randHex(t)[:12],
	}); retry {
		t.Fatal("joined fact returned retryable")
	}
}

func (f *fixture) leftFact(t *testing.T, callID, user, session string) {
	t.Helper()
	if retry := f.svc.ApplyFact(apicontext.New(), &mediaprovider.Fact{
		Kind: mediaprovider.FactParticipantLeft, Room: mediaprovider.RoomRef{Name: callID},
		UserID: user, Session: mediaprovider.SessionID(session), OccurredAt: f.clock.Now(),
		ProviderEventID: "evt-" + randHex(t)[:12],
	}); retry {
		t.Fatal("left fact returned retryable")
	}
}

// hasTask queries the task table directly (the tests share the same temporary database, so assertions cannot count claims).
func hasTask(t *testing.T, f *fixture, kind, callID string) bool {
	t.Helper()
	// The call_id column of the nostr task table holds the task key <call_id>:<kind>, and the real call id is in call_ref.
	table, col := "call_nostr_publish_tasks", "call_ref"
	if kind == "room" {
		table, col = "call_room_delete_tasks", "room_name"
	}
	rows, err := f.db.QueryContext(apicontext.New(),
		"SELECT EXISTS(SELECT 1 FROM "+table+" WHERE "+col+"=$1)", callID)
	if err != nil {
		t.Fatalf("hasTask: %v", err)
	}
	defer rows.Close()
	var exists bool
	if rows.Next() {
		if err := rows.Scan(&exists); err != nil {
			t.Fatalf("hasTask scan: %v", err)
		}
	}
	return exists
}

// ---------- Nostr / conversation adapter test helpers ----------

func testEnvWithoutNostr() config.Env { return config.Env{} }

func testEnvWithNostr() config.Env {
	cfg := config.Env{}
	cfg.Nostr = config.Nostr{
		RequestPubkey: "pub", RequestPrikey: "prik", Relays: []string{"wss://relay.example"},
	}
	return cfg
}
