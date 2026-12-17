package cron

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// A loop that panics is logged at ERROR with its stack and started again; it stops for good when ctx is cancelled.
func TestRunLoopRecoversAndRestarts(t *testing.T) {
	c, restore := log.CaptureForTest("info")
	defer restore()
	ctx, cancel := context.WithCancel(context.Background())
	var runs atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		runLoop(ctx, "scanner", func() {
			if runs.Add(1) <= 2 {
				panic("bad round")
			}
			<-ctx.Done() // the third start runs normally until cancelled
		}, time.Millisecond)
	}()
	for i := 0; i < 200 && runs.Load() < 3; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if runs.Load() != 3 {
		t.Fatalf("loop started %d times, want 3", runs.Load())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runLoop did not return after cancel")
	}
	out := c.String()
	if n := strings.Count(out, `"msg":"[Cron] background loop scanner: panic recovered"`); n != 2 {
		t.Errorf("want 2 recovered-panic lines, got %d: %s", n, out)
	}
	if !strings.Contains(out, `"stacktrace":`) || !strings.Contains(out, `"level":"error"`) {
		t.Errorf("stack / level missing: %s", out)
	}
}
