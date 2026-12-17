package log

import commonlog "github.com/MosaviOrg/Mosavi-Go-Common/log"

// KVLogger writes leveled lines made of a constant message and alternating key/value pairs (the log/slog style):
//
//	log.KV().Warn("svcstream: read failed, retrying", "service", svc, "err", err)
//
// It has the method set of the Go-Common logsink.Logger, so it is the value to pass to the Go-Common packages that take
// a leveled logger, for example svcstream.Consumer{Logger: log.KV()}. The configured level applies: Debug lines are
// dropped unless the service runs at debug.
type KVLogger struct{}

// KV returns a KVLogger on the service logger.
func KV() KVLogger { return KVLogger{} }

// Every method forwards to the Go-Common logger, which skips two frames (this method and Go-Common's own), so the
// caller field points at the line that logged, as for Infof and the other package functions.

func (KVLogger) Debug(msg string, keysAndValues ...any) { commonlog.KV().Debug(msg, keysAndValues...) }
func (KVLogger) Info(msg string, keysAndValues ...any)  { commonlog.KV().Info(msg, keysAndValues...) }
func (KVLogger) Warn(msg string, keysAndValues ...any)  { commonlog.KV().Warn(msg, keysAndValues...) }
func (KVLogger) Error(msg string, keysAndValues ...any) { commonlog.KV().Error(msg, keysAndValues...) }
