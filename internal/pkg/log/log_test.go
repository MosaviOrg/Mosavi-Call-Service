package log

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	"go.uber.org/zap/zapcore"
)

// lines parses the captured JSON lines.
func lines(t *testing.T, c *Capture) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(c.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("not a JSON line: %q", l)
		}
		out = append(out, m)
	}
	return out
}

func TestParseLevel(t *testing.T) {
	for in, want := range map[string]zapcore.Level{"": zapcore.InfoLevel, "DEBUG": zapcore.DebugLevel, "warning": zapcore.WarnLevel, "error": zapcore.ErrorLevel} {
		if got, err := ParseLevel(in); err != nil || got != want {
			t.Errorf("ParseLevel(%q) = %v, %v", in, got, err)
		}
	}
	if got, err := ParseLevel("verbose"); err == nil || got != zapcore.InfoLevel {
		t.Errorf("unknown level: %v, %v", got, err)
	}
	c, restore := CaptureForTest("loud")
	defer restore()
	Infof("still written")
	if !strings.Contains(c.String(), "still written") {
		t.Error("an unknown level must fall back to info")
	}
}

// The configured level applies, lines are JSON, and the caller is the line that called the logger (not a wrapper).
func TestLevelFormatAndCaller(t *testing.T) {
	c, restore := CaptureForTest("warn")
	defer restore()
	Infof("hidden")
	WithTraceIds("t1", "r1").WithFields(String("callId", "c1")).Warnf("shown %d", 1)
	got := lines(t, c)
	if len(got) != 1 {
		t.Fatalf("want 1 line, got %d: %s", len(got), c.String())
	}
	l := got[0]
	if l["level"] != "warn" || l["msg"] != "shown 1" || l["trace.id"] != "t1" || l["callId"] != "c1" {
		t.Errorf("line = %v", l)
	}
	if caller, _ := l["caller"].(string); !strings.HasPrefix(caller, "log/log_test.go:") {
		t.Errorf("caller = %q, want this test file", caller)
	}
	if Zap() == nil || !Zap().Core().Enabled(zapcore.WarnLevel) || Zap().Core().Enabled(zapcore.InfoLevel) {
		t.Error("the fx logger must follow the configured level")
	}
}

// Test values are built from parts so that secret scanners do not take them for real credentials.
var (
	testUser = "call" + "svc"
	testPass = "pw" + "%zz" + "q"
)

func TestSafeErr(t *testing.T) {
	if got := SafeErr(fmt.Errorf("query: %w", &pq.Error{Code: "28P01", Message: `password authentication failed for user "` + testUser + `"`})); got != "pq: SQLSTATE 28P01 (invalid_password)" {
		t.Errorf("pq: %q", got)
	}
	_, perr := url.Parse("postgres://" + testUser + ":" + testPass + "@db.internal:5432/calls")
	if perr == nil {
		t.Fatal("expected a parse error")
	}
	if got := SafeErr(perr); strings.Contains(got, testPass) || strings.Contains(got, "zz") || strings.Contains(got, testUser) {
		t.Errorf("parse error leaks: %q", got)
	}
	ue := &url.Error{Op: "Post", URL: "https://push.example.com/api/push?api_key=abc",
		Err: &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(10, 9, 8, 7), Port: 443}, Err: errors.New("connection refused")}}
	got := SafeErr(fmt.Errorf("moss: request failed: %w", ue))
	if strings.Contains(got, "api_key") || strings.Contains(got, "10.9.8.7") || !strings.HasPrefix(got, "Post: dial tcp") {
		t.Errorf("url error: %q", got)
	}
	if SafeErr(nil) != "<nil>" {
		t.Error("nil")
	}
}

func TestScrubAndClip(t *testing.T) {
	in := "dial postgres://" + testUser + ":" + testPass + "@db:5432/x?sslmode=disable host=db user=" + testUser +
		` password=secret role "` + testUser + `" 192.168.1.2:6379 [fe80::1]:6379 https://api.example.com/v1?api_key=k`
	got := Scrub(in)
	for _, leak := range []string{testUser, "zz", "secret", "192.168.1.2", "fe80::1", "api_key=k", "/v1"} {
		if strings.Contains(got, leak) {
			t.Errorf("Scrub leaves %q: %q", leak, got)
		}
	}
	if got := Clip(strings.Repeat("a", 300), 200); len(got) != 203 {
		t.Errorf("Clip length = %d", len(got))
	}
}

func TestLimiter(t *testing.T) {
	c, restore := CaptureForTest("debug")
	defer restore()
	now := time.Unix(1_700_000_000, 0)
	l := NewLimiter(time.Minute)
	l.now = func() time.Time { return now }
	l.Warnf(nil, "drop %d", 1)
	l.Warnf(nil, "drop %d", 2)
	l.Errorf(nil, "drop %d", 3)
	now = now.Add(61 * time.Second)
	l.Errorf(nil, "drop %d", 4)
	got := lines(t, c)
	want := []string{"warn|drop 1", "debug|drop 2", "debug|drop 3", "error|drop 4 (2 similar lines since the previous one were written at DEBUG)"}
	if len(got) != len(want) {
		t.Fatalf("got %d lines", len(got))
	}
	for i, w := range want {
		if g := fmt.Sprintf("%s|%s", got[i]["level"], got[i]["msg"]); g != w {
			t.Errorf("line %d = %q, want %q", i, g, w)
		}
	}
}

func TestFailStreak(t *testing.T) {
	c, restore := CaptureForTest("debug")
	defer restore()
	f := NewFailStreak(3)
	f.OK(nil, "claim") // no failures: nothing written
	for i := 0; i < 4; i++ {
		f.Failf(nil, "claim failed")
	}
	f.OK(nil, "claim")
	got := lines(t, c)
	want := []string{"warn", "warn", "error", "debug", "info"}
	if len(got) != len(want) {
		t.Fatalf("got %d lines: %s", len(got), c.String())
	}
	for i, w := range want {
		if got[i]["level"] != w {
			t.Errorf("line %d level = %v, want %s (%v)", i, got[i]["level"], w, got[i]["msg"])
		}
	}
	if !strings.Contains(got[4]["msg"].(string), "claim recovered after 4 consecutive failures") {
		t.Errorf("recovery line = %v", got[4]["msg"])
	}
}

func TestKeyedLimiter(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	k := NewKeyedLimiter(time.Hour)
	k.now = func() time.Time { return now }
	if !k.Allow("a") || k.Allow("a") || !k.Allow("b") {
		t.Fatal("first per key allowed, repeat refused")
	}
	now = now.Add(time.Hour)
	if !k.Allow("a") {
		t.Fatal("allowed again after the interval")
	}
}

// A panic is logged once at ERROR with the value and the stack, and does not escape.
func TestProtectAndGo(t *testing.T) {
	c, restore := CaptureForTest("info")
	defer restore()
	if !Protect(WithTraceIds("t", "r"), "[Test] loop", func() { panic("boom") }) {
		t.Fatal("Protect must report the panic")
	}
	if Protect(nil, "[Test] loop", func() {}) {
		t.Fatal("no panic, no report")
	}
	done := make(chan struct{})
	Go(nil, "[Test] goroutine", func() { defer close(done); panic("bang") })
	<-done
	time.Sleep(10 * time.Millisecond) // the deferred log line runs after close(done)
	got := lines(t, c)
	if len(got) != 2 {
		t.Fatalf("want 2 lines, got %d: %s", len(got), c.String())
	}
	if got[0]["level"] != "error" || got[0]["panic"] != "boom" || got[0]["msg"] != "[Test] loop: panic recovered" {
		t.Errorf("line = %v", got[0])
	}
	if st, _ := got[0]["stacktrace"].(string); !strings.Contains(st, "TestProtectAndGo") {
		t.Errorf("stack missing: %q", st)
	}
	if got[1]["panic"] != "bang" {
		t.Errorf("goroutine line = %v", got[1])
	}
}
