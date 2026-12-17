// Package log is the logging adapter layer of the call service.
//
// Business code accesses the log package of go-common uniformly through this package; this file is a thin wrapper layer
// that forwards to github.com/MosaviOrg/Mosavi-Go-Common/log and keeps the existing API shape
// (the 10 package-level global functions Infof/Errorf/... are unchanged, so hundreds of call sites need no change).
//
// When go-common is upgraded or its implementation is replaced, only this file needs to change and business code is unaffected.
package log

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	commonlog "github.com/MosaviOrg/Mosavi-Go-Common/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func init() {
	// Default until the configuration is read (info, JSON on stderr); config.NewEnv calls InitLogger with the configured
	// level (basic.logLevel).
	_ = InitLogger("")
}

// callerSkip: every line goes through two wrappers (this package, then go-common), so two frames are skipped to report
// the line that called log.Infof / logger.Warnf etc. as the caller.
const callerSkip = 2

var (
	zapMu sync.RWMutex
	// zapLogger is a plain zap logger with the same format and level as the go-common logger, for libraries that need a
	// *zap.Logger (fx events).
	zapLogger *zap.Logger
)

// InitLogger (re)initializes logging: JSON lines on stderr (keys ts, level, caller, msg) at level (debug / info / warn /
// error; "" = info). An unknown level falls back to info and is returned as an error (logging is set up either way).
func InitLogger(level string) error {
	return initLogger(level, os.Stderr)
}

func initLogger(level string, w io.Writer) error {
	lvl, levelErr := ParseLevel(level)
	if err := commonlog.Init(
		commonlog.WithLevelString(lvl.String()),
		commonlog.WithOutput(w),
		commonlog.WithCallerSkip(callerSkip),
	); err != nil {
		return err
	}
	enc := zap.NewProductionEncoderConfig()
	enc.TimeKey, enc.LevelKey, enc.CallerKey, enc.MessageKey = "ts", "level", "caller", "msg"
	enc.EncodeLevel = zapcore.LowercaseLevelEncoder
	enc.EncodeTime = zapcore.ISO8601TimeEncoder
	enc.EncodeCaller = zapcore.ShortCallerEncoder
	z := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(enc), zapcore.AddSync(w), zap.NewAtomicLevelAt(lvl)), zap.AddCaller())
	zapMu.Lock()
	zapLogger = z
	zapMu.Unlock()
	return levelErr
}

// ParseLevel parses a configured log level ("" = info). An unknown value returns info and an error.
func ParseLevel(level string) (zapcore.Level, error) {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "", "info":
		return zapcore.InfoLevel, nil
	case "debug":
		return zapcore.DebugLevel, nil
	case "warn", "warning":
		return zapcore.WarnLevel, nil
	case "error":
		return zapcore.ErrorLevel, nil
	default:
		return zapcore.InfoLevel, fmt.Errorf("unknown log level %q, using info", level)
	}
}

// Zap returns a *zap.Logger with the same format and level as the service logger (for fx events).
func Zap() *zap.Logger {
	zapMu.RLock()
	defer zapMu.RUnlock()
	return zapLogger
}

// Shutdown flushes buffered log lines; called in an fx OnStop.
func Shutdown(ctx context.Context) error {
	if z := Zap(); z != nil {
		_ = z.Sync()
	}
	return commonlog.Shutdown(ctx)
}

// ContextLogger is a chained logger carrying trace fields.
type ContextLogger struct {
	inner *commonlog.ContextLogger
}

// Field is the structured field type of go-common (an alias of zap.Field).
// The ContextLogger of go-common has no zap-style variadic key-value methods such as Warnw/Infow,
// so structured fields are always attached through WithFields, and this package forwards them faithfully.
type Field = commonlog.Field

func String(key, val string) Field               { return commonlog.String(key, val) }
func Int(key string, val int) Field              { return commonlog.Int(key, val) }
func Int64(key string, val int64) Field          { return commonlog.Int64(key, val) }
func Float64(key string, val float64) Field      { return commonlog.Float64(key, val) }
func Bool(key string, val bool) Field            { return commonlog.Bool(key, val) }
func Duration(key string, v time.Duration) Field { return commonlog.Duration(key, v) }
func Time(key string, val time.Time) Field       { return commonlog.Time(key, val) }
func Any(key string, val any) Field              { return commonlog.Any(key, val) }
func ErrorField(err error) Field                 { return commonlog.ErrorField(err) }

// WithFields attaches structured fields in a chain (for identifiers such as callId that must be filtered precisely on the log aggregation platform).
func (cl *ContextLogger) WithFields(fields ...Field) *ContextLogger {
	return &ContextLogger{inner: cl.inner.WithFields(fields...)}
}

// WithError attaches an error field in a chain (the key is always "error").
func (cl *ContextLogger) WithError(err error) *ContextLogger {
	return &ContextLogger{inner: cl.inner.WithError(err)}
}

// WithTraceId creates a ContextLogger with a single TraceId field.
func WithTraceId(traceId string) *ContextLogger {
	return &ContextLogger{inner: commonlog.WithTraceId(traceId)}
}

// WithTraceIds creates a ContextLogger with TraceId and RootTraceId fields.
func WithTraceIds(traceId, rootTraceId string) *ContextLogger {
	return &ContextLogger{inner: commonlog.WithTraceIds(traceId, rootTraceId)}
}

// WithContext extracts the trace fields from ctx.
func WithContext(ctx context.Context) *ContextLogger {
	return &ContextLogger{inner: commonlog.WithContext(ctx)}
}

// ===== the 10 ContextLogger methods (explicitly forwarded to inner) =====

func (cl *ContextLogger) Infof(template string, args ...interface{}) {
	cl.inner.Infof(template, args...)
}
func (cl *ContextLogger) Info(args ...interface{}) { cl.inner.Info(args...) }
func (cl *ContextLogger) Errorf(template string, args ...interface{}) {
	cl.inner.Errorf(template, args...)
}
func (cl *ContextLogger) Error(args ...interface{}) { cl.inner.Error(args...) }
func (cl *ContextLogger) Warnf(template string, args ...interface{}) {
	cl.inner.Warnf(template, args...)
}
func (cl *ContextLogger) Warn(args ...interface{}) { cl.inner.Warn(args...) }
func (cl *ContextLogger) Debugf(template string, args ...interface{}) {
	cl.inner.Debugf(template, args...)
}
func (cl *ContextLogger) Debug(args ...interface{}) { cl.inner.Debug(args...) }
func (cl *ContextLogger) Fatalf(template string, args ...interface{}) {
	cl.inner.Fatalf(template, args...)
}
func (cl *ContextLogger) Fatal(args ...interface{}) { cl.inner.Fatal(args...) }

// ===== the 10 package-level global methods (explicitly forwarded, original API kept) =====

func Infof(template string, args ...interface{})  { commonlog.Infof(template, args...) }
func Info(args ...interface{})                    { commonlog.Info(args...) }
func Errorf(template string, args ...interface{}) { commonlog.Errorf(template, args...) }
func Error(args ...interface{})                   { commonlog.Error(args...) }
func Warnf(template string, args ...interface{})  { commonlog.Warnf(template, args...) }
func Warn(args ...interface{})                    { commonlog.Warn(args...) }
func Debugf(template string, args ...interface{}) { commonlog.Debugf(template, args...) }
func Debug(args ...interface{})                   { commonlog.Debug(args...) }
func Fatalf(template string, args ...interface{}) { commonlog.Fatalf(template, args...) }
func Fatal(args ...interface{})                   { commonlog.Fatal(args...) }

// Capture collects the log lines written while a test runs (see CaptureForTest). Safe for concurrent writers.
type Capture struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (c *Capture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

// String returns the lines written so far (one JSON object per line).
func (c *Capture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// CaptureForTest sends every log line to a Capture at level until restore is called (which goes back to stderr at info).
// Only for tests; tests that use it must not run in parallel.
func CaptureForTest(level string) (c *Capture, restore func()) {
	c = &Capture{}
	_ = initLogger(level, c)
	return c, func() { _ = InitLogger("") }
}
