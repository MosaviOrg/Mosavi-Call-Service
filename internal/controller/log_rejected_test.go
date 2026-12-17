package controller

import (
	"errors"
	"strings"
	"testing"

	"github.com/lib/pq"
	"go.uber.org/zap/zapcore"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

func TestRejectLevel(t *testing.T) {
	cases := map[xerror.Code]zapcore.Level{
		xerror.CodeInternalError:        zapcore.ErrorLevel,
		xerror.CodeDatabaseError:        zapcore.ErrorLevel,
		xerror.CodeDecryptRequestFailed: zapcore.DebugLevel,
		xerror.CodeInvalidParam:         zapcore.InfoLevel,
		xerror.CodeCalleeBusy:           zapcore.InfoLevel,
		xerror.CodeCallStateInvalid:     zapcore.InfoLevel,
		xerror.CodeCallRateLimited:      zapcore.InfoLevel,
	}
	for code, want := range cases {
		if got := rejectLevel(code); got != want {
			t.Errorf("rejectLevel(%d) = %v, want %v", code, got, want)
		}
	}
}

// An internal error is one ERROR line with its sanitised cause and the call id; a business refusal stays INFO.
func TestLogRejected(t *testing.T) {
	c, restore := log.CaptureForTest("debug")
	defer restore()
	cause := &pq.Error{Code: "08006", Message: `connection to 10.1.2.3 failed for user "svc"`}
	internal := &xerror.BizError{Code: xerror.CodeInternalError, Message: "internal error: " + cause.Error(), CallID: "call-1", Cause: cause}
	logRejected(log.WithTraceIds("t", "r"), internal, "[Call][EndCall] callId=%s", "call-1")
	logRejected(log.WithTraceIds("t", "r"), xerror.Errf(xerror.CodeCalleeBusy, "callee busy"), "[Call][CreateCall] actor=%s", "ab12...cd34")
	out := strings.Split(strings.TrimSpace(c.String()), "\n")
	if len(out) != 2 {
		t.Fatalf("want 2 lines, got %d: %s", len(out), c.String())
	}
	if !strings.Contains(out[0], `"level":"error"`) || !strings.Contains(out[0], `"callId":"call-1"`) ||
		!strings.Contains(out[0], "failed code=8501 err=internal error: pq: SQLSTATE 08006") {
		t.Errorf("internal error line = %s", out[0])
	}
	if strings.Contains(out[0], "10.1.2.3") || strings.Contains(out[0], `\"svc\"`) {
		t.Errorf("cause not sanitised: %s", out[0])
	}
	if !strings.Contains(out[1], `"level":"info"`) || !strings.Contains(out[1], "rejected code=8602 msg=callee busy") {
		t.Errorf("refusal line = %s", out[1])
	}
	// A message without a typed cause is scrubbed as text.
	c2, restore2 := log.CaptureForTest("debug")
	defer restore2()
	logRejected(log.WithTraceIds("", ""), xerror.Errf(xerror.CodeInternalError, "internal error: "+errors.New("dial tcp 10.4.5.6:5432: refused").Error()), "[CallSync][ActiveCalls]")
	if strings.Contains(c2.String(), "10.4.5.6") {
		t.Errorf("message not scrubbed: %s", c2.String())
	}
}
