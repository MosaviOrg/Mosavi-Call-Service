// Package cron starts the long-running tasks: the 5s deadline scan + 30s presence reconciliation +
// the room-deletion / Nostr publishing worker.
package cron

import (
	"context"
	"sync"
	"time"

	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
)

func Module() fx.Option {
	return fx.Module("cron",
		fx.Provide(func(svc *service.Service) *Scheduler { return NewScheduler(svc) }),
		fx.Invoke(register),
	)
}

// Runner is the set of long-running loops (implemented by *service.Service; replaceable in tests).
// Each method blocks and returns when ctx is cancelled.
type Runner interface {
	RunScanner(ctx *apicontext.ApiContext)
	RunReconciler(ctx *apicontext.ApiContext)
	RunWorkers(ctx *apicontext.ApiContext)
}

// Scheduler owns starting and stopping the background loops. Stop cancels them and **waits** for them to exit (bounded by the caller's ctx).
//
// Shutdown order (SIGTERM): the OnStop of the HTTP server calls Stop first, then Shutdown drains requests, so the background loops
// stop first and do not start a new scan / reconciliation round inside the shutdown window (during a rolling release the new instance is already taking over,
// and outbound calls and transactions of this round cut short by the process exit would only leave half-finished work that the next round has to converge).
// fx runs OnStop in reverse registration order and the cron module is registered before HTTP, so relying on the fx order alone
// the background loops would stop only **after** HTTP has drained; therefore the OnStop of HTTP calls it explicitly first. This module's own OnStop
// also calls it once (idempotent), so setups without an HTTP server (tests) stop cleanly too.
type Scheduler struct {
	runner Runner

	mu      sync.Mutex
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	stopped bool
}

func NewScheduler(r Runner) *Scheduler { return &Scheduler{runner: r} }

// Start starts all background loops (must be called only once).
func (s *Scheduler) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil || s.stopped {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	// Background tasks use apicontext.New(): each long-running loop has its own root trace,
	// and each round inside the loop derives a child trace through Trace(), so it can be traced like a request.
	for _, loop := range []struct {
		name string
		run  func(*apicontext.ApiContext)
	}{
		{"scanner", s.runner.RunScanner}, {"reconciler", s.runner.RunReconciler}, {"workers", s.runner.RunWorkers},
	} {
		loopCtx := apicontext.New()
		loopCtx.Context = ctx
		s.wg.Add(1)
		go func(name string, run func(*apicontext.ApiContext)) {
			defer s.wg.Done()
			runLoop(ctx, name, func() { run(loopCtx) }, loopRestartDelay)
		}(loop.name, loop.run)
	}
}

// loopRestartDelay is the pause before a background loop that panicked is started again.
const loopRestartDelay = time.Second

// runLoop runs a background loop until ctx is cancelled. A panic inside the loop is logged once at ERROR with its stack
// and the loop is started again after delay, so one bad round neither ends the process nor stops the loop for good.
func runLoop(ctx context.Context, name string, run func(), delay time.Duration) {
	for {
		if !log.Protect(nil, "[Cron] background loop "+name, run) {
			return // the loop returned: ctx was cancelled
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// Stop cancels all loops and waits for them to exit; once ctx expires it stops waiting (returns ctx.Err()). It may be called repeatedly.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	cancel := s.cancel
	first := !s.stopped
	s.stopped = true
	s.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		if first {
			log.Info("[Cron] background loops stopped")
		}
		return nil
	case <-ctx.Done():
		log.Warnf("[Cron] background loops still running at stop deadline: %v", ctx.Err())
		return ctx.Err()
	}
}

func register(lc fx.Lifecycle, sched *Scheduler) {
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			sched.Start()
			return nil
		},
		OnStop: sched.Stop,
	})
}
