package infra

import (
	"context"
	"database/sql"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// Values with every character that breaks a hand-built URL, built from parts so that secret scanners do not take
// them for real credentials.
var (
	dsnTestUser = "call" + "@svc:x"
	dsnTestPass = "p@ss/w?rd%" + "2F:#&=" + "zz"
)

// The password (and the user) reach lib/pq unchanged, whatever characters they contain.
func TestBuildDSNRoundTrip(t *testing.T) {
	cfg := config.Env{Sql: config.DB{Host: "db.internal", Port: 5432, User: dsnTestUser, Password: dsnTestPass,
		Database: "calls", SSLMode: "require", Timezone: "Asia/Tokyo"}}
	kv, err := pq.ParseURL(buildDSN(cfg, "callsvc"))
	if err != nil {
		t.Fatalf("lib/pq cannot parse the DSN: %s", log.SafeErr(err))
	}
	for _, want := range []string{
		"password='" + dsnTestPass + "'", "user='" + dsnTestUser + "'", "host='db.internal'", "port='5432'",
		"dbname='calls'", "sslmode='require'", "timezone='Asia/Tokyo'", "search_path='callsvc'",
	} {
		if !strings.Contains(kv, want) {
			t.Errorf("parsed DSN lacks %q", want)
		}
	}
}

// A refused connection gives an error whose logged form names neither the password, the user nor the address.
func TestConnectErrorWithoutSecrets(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close() // nothing listens there any more
	cfg := config.Env{Sql: config.DB{Host: "127.0.0.1", Port: uint(port), User: dsnTestUser, Password: dsnTestPass,
		Database: "calls", SSLMode: "disable"}}
	db, err := sql.Open("postgres", buildDSN(cfg, ""))
	if err != nil {
		t.Fatal(log.SafeErr(err))
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = db.PingContext(ctx)
	if err == nil {
		t.Fatal("expected a connection error")
	}
	got := log.SafeErr(err)
	for _, leak := range []string{dsnTestPass, "p@ss", "w?rd", dsnTestUser, "127.0.0.1"} {
		if strings.Contains(got, leak) {
			t.Errorf("logged error contains %q: %s", leak, got)
		}
	}
	// The start-up path wraps the same way.
	if _, _, err := GenCallClient(cfg, ""); err == nil || strings.Contains(err.Error(), dsnTestPass) || strings.Contains(err.Error(), "127.0.0.1") {
		t.Errorf("GenCallClient error = %v", err)
	}
}

// go-redis' own lines go through the service logger without the server address.
func TestRedisLoggersScrub(t *testing.T) {
	c, restore := log.CaptureForTest("debug")
	defer restore()
	redisLog = log.NewLimiter(0)
	redisLogger{}.Printf(context.Background(), "redis: connection pool: failed to dial after %d attempts: %s", 5, "dial tcp 10.0.3.4:6379: connect: connection refused")
	_, _ = redisV6Writer{}.Write([]byte("redis: discarding bad connection to 10.0.3.5:6379\n"))
	out := c.String()
	if strings.Count(out, `"level":"warn"`) != 2 || strings.Contains(out, "10.0.3.4") || strings.Contains(out, "10.0.3.5") {
		t.Errorf("redis lines = %s", out)
	}
}
