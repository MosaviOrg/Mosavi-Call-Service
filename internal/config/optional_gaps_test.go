package config

import (
	"strings"
	"testing"
)

func TestOptionalGaps(t *testing.T) {
	var e Env
	if g := strings.Join(e.OptionalGaps(), ","); !strings.Contains(g, "moss.PushServiceBaseUrl") {
		t.Fatalf("an empty config should list PushServiceBaseUrl, got %s", g)
	}
	e.Moss.PushServiceBaseUrl = "http://127.0.0.1:8029"
	if g := strings.Join(e.OptionalGaps(), ","); strings.Contains(g, "PushServiceBaseUrl") {
		t.Fatalf("a configured setting must not be listed, got %s", g)
	}
}
