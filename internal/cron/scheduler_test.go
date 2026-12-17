package cron

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// Every loop of fakeRunner blocks until ctx is cancelled, then lingers before exiting (simulating a round that is finishing).
type fakeRunner struct {
	linger  time.Duration
	running atomic.Int32
	exited  atomic.Int32
}

func (f *fakeRunner) loop(ctx *apicontext.ApiContext) {
	f.running.Add(1)
	<-ctx.Done()
	time.Sleep(f.linger)
	f.exited.Add(1)
}

func (f *fakeRunner) RunScanner(ctx *apicontext.ApiContext)    { f.loop(ctx) }
func (f *fakeRunner) RunReconciler(ctx *apicontext.ApiContext) { f.loop(ctx) }
func (f *fakeRunner) RunWorkers(ctx *apicontext.ApiContext)    { f.loop(ctx) }

func waitRunning(t *testing.T, r *fakeRunner, n int32) {
	t.Helper()
	for i := 0; i < 100 && r.running.Load() < n; i++ {
		time.Sleep(5 * time.Millisecond)
	}
	if got := r.running.Load(); got != n {
		t.Fatalf("running loops = %d, want %d", got, n)
	}
}

// Stop cancels and **waits** until all three loops have exited (scan / reconciliation / worker are independent).
func TestSchedulerStopWaitsForLoops(t *testing.T) {
	r := &fakeRunner{linger: 50 * time.Millisecond}
	s := NewScheduler(r)
	s.Start()
	waitRunning(t, r, 3)
	if err := s.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := r.exited.Load(); got != 3 {
		t.Fatalf("Stop must wait for all loops, exited = %d", got)
	}
	// Idempotent: a second Stop (the OnStop of fx itself) returns immediately.
	if err := s.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	// After a stop it cannot be started again by Start.
	s.Start()
	if got := r.running.Load(); got != 3 {
		t.Fatalf("Start after Stop must be a no-op, running = %d", got)
	}
}

// The wait is bounded by the caller's ctx: if the loops are slow to exit it returns on time and does not block shutdown.
func TestSchedulerStopHonoursDeadline(t *testing.T) {
	r := &fakeRunner{linger: time.Second}
	s := NewScheduler(r)
	s.Start()
	waitRunning(t, r, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := s.Stop(ctx); err == nil {
		t.Fatal("want deadline error when loops outlive the stop budget")
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("Stop overran its budget: %v", d)
	}
}
