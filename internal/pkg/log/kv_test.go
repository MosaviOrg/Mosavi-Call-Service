package log

import (
	"strings"
	"testing"

	"github.com/MosaviOrg/Mosavi-Go-Common/logsink"
)

// KV is the leveled logger handed to Go-Common packages: the configured level applies, the key/value pairs become
// fields, and the caller is the line that logged.
func TestKVLevelsFieldsAndCaller(t *testing.T) {
	c, restore := CaptureForTest("info")
	defer restore()
	var l logsink.Logger = KV()
	l.Debug("kv debug hidden", "k", 1)
	l.Warn("kv warn", "service", "callsvc", "suppressed", 2)
	l.Error("kv error", "id", "1-0")
	got := lines(t, c)
	if len(got) != 2 {
		t.Fatalf("want 2 lines (debug dropped at info), got %d: %s", len(got), c.String())
	}
	if got[0]["level"] != "warn" || got[0]["msg"] != "kv warn" || got[0]["service"] != "callsvc" || got[0]["suppressed"] != float64(2) {
		t.Errorf("warn line = %v", got[0])
	}
	if got[1]["level"] != "error" || got[1]["id"] != "1-0" {
		t.Errorf("error line = %v", got[1])
	}
	for _, line := range got {
		if caller, _ := line["caller"].(string); !strings.HasPrefix(caller, "log/kv_test.go:") {
			t.Errorf("caller = %q, want this test file", caller)
		}
	}

	c2, restore2 := CaptureForTest("debug")
	defer restore2()
	KV().Debug("kv debug shown")
	if !strings.Contains(c2.String(), `"msg":"kv debug shown"`) {
		t.Errorf("debug line missing at debug: %s", c2.String())
	}
}
