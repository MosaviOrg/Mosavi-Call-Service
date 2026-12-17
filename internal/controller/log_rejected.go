package controller

import (
	"fmt"

	"go.uber.org/zap/zapcore"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// rejectLevel is the level of the one line a refused call operation writes: ERROR for internal and database errors
// (8501 / 8502: a server fault, the client only sees the code), DEBUG for a request that could not be decrypted, INFO
// for the business refusals (busy, state, rate limit, membership, invalid parameters), which are the entry point of
// "why did this call fail" investigations.
func rejectLevel(code xerror.Code) zapcore.Level {
	switch code {
	case xerror.CodeInternalError, xerror.CodeDatabaseError:
		return zapcore.ErrorLevel
	case xerror.CodeDecryptRequestFailed:
		return zapcore.DebugLevel
	default:
		return zapcore.InfoLevel
	}
}

// logRejected writes the one line of a refused call operation (see rejectLevel). The message is "<prefix> code=<code>
// msg=<diagnostic>"; the diagnostic of an internal error is its sanitised cause.
func logRejected(logger *log.ContextLogger, bizErr *xerror.BizError, format string, args ...interface{}) {
	if bizErr.CallID != "" {
		logger = logger.WithFields(log.String("callId", bizErr.CallID))
	}
	detail := log.Scrub(bizErr.Message)
	if bizErr.Cause != nil {
		detail = "internal error: " + log.SafeErr(bizErr.Cause)
	}
	line := fmt.Sprintf(format, args...)
	switch rejectLevel(bizErr.Code) {
	case zapcore.ErrorLevel:
		logger.Errorf("%s failed code=%d err=%s", line, bizErr.Code, detail)
	case zapcore.DebugLevel:
		logger.Debugf("%s rejected code=%d msg=%s", line, bizErr.Code, detail)
	default:
		logger.Infof("%s rejected code=%d msg=%s", line, bizErr.Code, detail)
	}
}
