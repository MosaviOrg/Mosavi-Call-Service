package service

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// The ring status reason is free text from the request body: only known values are logged.
func TestRingReasonLabel(t *testing.T) {
	for in, want := range map[string]string{"": "none", " Filtered ": "filtered", "dnd": "dnd", "focus": "focus",
		"my secret note": "other", strings.Repeat("x", 32): "other"} {
		if got := ringReasonLabel(in); got != want {
			t.Errorf("ringReasonLabel(%q) = %q, want %q", in, got, want)
		}
	}
}

// One line per failed delivery: ERROR for an encryption failure, WARN for stream write failures, with the count.
func TestLogSendFailure(t *testing.T) {
	c, restore := log.CaptureForTest("debug")
	defer restore()
	d := Delivery{Targets: []string{"a", "b", "c"}, Event: Event{Cmd: CmdIncoming, CallID: "call-9", StateVersion: 3}}
	logSendFailure(log.WithTraceIds("", ""), d, errors.Join(
		fmt.Errorf("stream send pubkey=ab12...cd34: %w", errors.New("dial tcp 10.3.3.3:6379: i/o timeout")),
		fmt.Errorf("stream send pubkey=ef56...gh78: %w", errors.New("i/o timeout"))))
	logSendFailure(log.WithTraceIds("", ""), d, errors.Join(fmt.Errorf("%w, not sent pubkey=ab12...cd34", ErrEncryptForward)))
	out := strings.Split(strings.TrimSpace(c.String()), "\n")
	if len(out) != 2 {
		t.Fatalf("want 2 lines, got %d", len(out))
	}
	if !strings.Contains(out[0], `"level":"warn"`) || !strings.Contains(out[0], "targets=3 failed=2") || strings.Contains(out[0], "10.3.3.3") {
		t.Errorf("stream failure line = %s", out[0])
	}
	if !strings.Contains(out[1], `"level":"error"`) || !strings.Contains(out[1], "failed=1") {
		t.Errorf("encryption failure line = %s", out[1])
	}
}

// A failed task attempt is WARN until it has failed taskEscalateAttempts times, then ERROR.
func TestLogTaskFailure(t *testing.T) {
	c, restore := log.CaptureForTest("debug")
	defer restore()
	logTaskFailure(log.WithTraceIds("", ""), taskEscalateAttempts-1, "attempt %d", 1)
	logTaskFailure(log.WithTraceIds("", ""), taskEscalateAttempts, "attempt %d", 2)
	out := strings.Split(strings.TrimSpace(c.String()), "\n")
	if len(out) != 2 || !strings.Contains(out[0], `"level":"warn"`) || !strings.Contains(out[1], `"level":"error"`) {
		t.Errorf("lines = %v", out)
	}
}

// A panic while handling one item of a round is logged with its stack; the other items are still handled.
func TestForEachBoundedRecoversPanic(t *testing.T) {
	c, restore := log.CaptureForTest("info")
	defer restore()
	var handled atomic.Int32
	forEachBounded(apicontext.New(), 2, []int{1, 2, 3, 4}, func(i int) {
		if i == 2 {
			panic("bad call")
		}
		handled.Add(1)
	})
	if handled.Load() != 3 {
		t.Errorf("handled = %d, want 3", handled.Load())
	}
	if out := c.String(); !strings.Contains(out, `"msg":"[Scanner] worker: panic recovered"`) || !strings.Contains(out, `"stacktrace":`) {
		t.Errorf("panic line missing: %s", out)
	}
}

// A panic in a delivery worker is logged with its stack and the call id, and does not end the worker.
func TestSendOneRecoversPanic(t *testing.T) {
	c, restore := log.CaptureForTest("info")
	defer restore()
	helper := &SwitchboardHelperService{} // no client: sending panics on the nil client
	helper.sendOne(0, Delivery{Targets: []string{"a"}, Event: Event{Cmd: CmdIncoming, CallID: "call-7"}, Ctx: apicontext.New()})
	out := c.String()
	if !strings.Contains(out, "panic recovered") || !strings.Contains(out, `"callId":"call-7"`) || !strings.Contains(out, `"stacktrace":`) {
		t.Errorf("panic line = %s", out)
	}
}
