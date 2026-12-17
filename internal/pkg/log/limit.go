package log

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"time"
)

// Limiter lets one line per interval through at its level (WARN / ERROR) and writes the others at DEBUG, for lines that
// a dependency outage or a flood of requests could repeat without bound. The next line written at the full level says
// how many lines were held back.
type Limiter struct {
	mu       sync.Mutex
	interval time.Duration
	next     time.Time
	held     int
	now      func() time.Time
}

// NewLimiter returns a Limiter that writes at most one line per interval at the full level.
func NewLimiter(interval time.Duration) *Limiter {
	return &Limiter{interval: interval, now: time.Now}
}

// allow reports whether a line may be written at the full level now and how many lines were held back before it.
func (l *Limiter) allow() (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.Before(l.next) {
		l.held++
		return false, 0
	}
	held := l.held
	l.held = 0
	l.next = now.Add(l.interval)
	return true, held
}

// Warnf writes the line at WARN when the limiter allows it, otherwise at DEBUG. logger may be nil (no trace fields).
func (l *Limiter) Warnf(logger *ContextLogger, template string, args ...interface{}) {
	logger = orGlobal(logger)
	l.write(logger.Warnf, logger.Debugf, template, args...)
}

// Errorf writes the line at ERROR when the limiter allows it, otherwise at DEBUG. logger may be nil (no trace fields).
func (l *Limiter) Errorf(logger *ContextLogger, template string, args ...interface{}) {
	logger = orGlobal(logger)
	l.write(logger.Errorf, logger.Debugf, template, args...)
}

func (l *Limiter) write(full, debugf func(string, ...interface{}), template string, args ...interface{}) {
	ok, held := l.allow()
	switch {
	case !ok:
		debugf(template, args...)
	case held > 0:
		full("%s (%d similar lines since the previous one were written at DEBUG)", fmt.Sprintf(template, args...), held)
	default:
		full(template, args...)
	}
}

// FailStreak tracks consecutive failures of a periodic operation (a claim, a scan): the first failures are WARN, from
// the threshold-th consecutive failure on the dependency counts as down and the line is ERROR (at most one per minute,
// the others at DEBUG); the first success after failures writes one INFO line.
type FailStreak struct {
	mu        sync.Mutex
	n         int
	threshold int
	lim       *Limiter
}

// NewFailStreak returns a FailStreak that escalates to ERROR at threshold consecutive failures.
func NewFailStreak(threshold int) *FailStreak {
	return &FailStreak{threshold: threshold, lim: NewLimiter(time.Minute)}
}

// Failf records a failure and logs it (see FailStreak). logger may be nil.
func (f *FailStreak) Failf(logger *ContextLogger, template string, args ...interface{}) {
	f.mu.Lock()
	f.n++
	n := f.n
	f.mu.Unlock()
	logger = orGlobal(logger)
	msg := fmt.Sprintf(template, args...)
	if n < f.threshold {
		logger.Warnf("%s (consecutive failures: %d)", msg, n)
		return
	}
	f.lim.Errorf(logger, "%s (consecutive failures: %d)", msg, n)
}

// OK records a success; after failures it logs one INFO line naming what recovered.
func (f *FailStreak) OK(logger *ContextLogger, what string) {
	f.mu.Lock()
	n := f.n
	f.n = 0
	f.mu.Unlock()
	if n > 0 {
		orGlobal(logger).Infof("%s recovered after %d consecutive failures", what, n)
	}
}

func orGlobal(logger *ContextLogger) *ContextLogger {
	if logger != nil {
		return logger
	}
	return WithContext(context.Background())
}

// Recovered logs a recovered panic once at ERROR with the panic value and the stack of the panicking goroutine (call it
// from the deferred function that called recover()). logger may be nil.
func Recovered(logger *ContextLogger, where string, recovered interface{}) {
	orGlobal(logger).
		WithFields(String("panic", fmt.Sprint(recovered)), String("stacktrace", string(debug.Stack()))).
		Errorf("%s: panic recovered", where)
}

// Protect runs fn; a panic is logged with Recovered instead of ending the process, and Protect reports it.
func Protect(logger *ContextLogger, where string, fn func()) (panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			Recovered(logger, where, r)
		}
	}()
	fn()
	return false
}

// Go runs fn in a new goroutine under Protect.
func Go(logger *ContextLogger, where string, fn func()) {
	go Protect(logger, where, fn)
}

// KeyedLimiter allows one line per key per interval, for a condition that repeats every round for the same object
// (the same call on every reconciliation). Keys older than the interval are dropped as new keys arrive.
type KeyedLimiter struct {
	mu       sync.Mutex
	interval time.Duration
	last     map[string]time.Time
	now      func() time.Time
}

// NewKeyedLimiter returns a KeyedLimiter with the given interval.
func NewKeyedLimiter(interval time.Duration) *KeyedLimiter {
	return &KeyedLimiter{interval: interval, last: map[string]time.Time{}, now: time.Now}
}

// Allow reports whether a line for key may be written now.
func (k *KeyedLimiter) Allow(key string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.now()
	if t, ok := k.last[key]; ok && now.Sub(t) < k.interval {
		return false
	}
	if len(k.last) >= 1024 {
		for key, t := range k.last {
			if now.Sub(t) >= k.interval {
				delete(k.last, key)
			}
		}
	}
	k.last[key] = now
	return true
}
