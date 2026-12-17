package config

import (
	"testing"
	"time"
)

// Disabled by default: without a [presence] section no new key is required and validation is unchanged.
func TestPresenceDisabledByDefault(t *testing.T) {
	e := validBase()
	e.Stream = validStream()
	if e.Presence.Enabled {
		t.Fatal("presence must be off by default")
	}
	if err := e.Validate(); err != nil {
		t.Fatalf("disabled presence must not add requirements: %v", err)
	}
}

func TestPresenceValidateWhenEnabled(t *testing.T) {
	base := validBase()
	base.Stream = validStream()
	cases := []struct {
		name string
		p    Presence
		ok   bool
	}{
		{"ok", Presence{Enabled: true, Category: "callsvc-presence-stream"}, true},
		{"ok with confirm", Presence{Enabled: true, Category: "callsvc-presence", ConfirmMs: 800}, true},
		{"missing category", Presence{Enabled: true}, false},
		{"downstream category", Presence{Enabled: true, Category: "callsvc"}, false},
		{"pre- category", Presence{Enabled: true, Category: "pre-callsvc-x"}, false},
		{"bad category chars", Presence{Enabled: true, Category: "a:b"}, false},
		{"negative confirm", Presence{Enabled: true, Category: "c", ConfirmMs: -1}, false},
	}
	for _, tc := range cases {
		e := base
		e.Presence = tc.p
		err := e.Validate()
		if (err == nil) != tc.ok {
			t.Errorf("%s: err=%v want ok=%v", tc.name, err, tc.ok)
		}
	}
}

func TestPresenceConfirmWindow(t *testing.T) {
	if got := (Presence{}).ConfirmWindow(); got != 1500*time.Millisecond {
		t.Fatalf("default confirm = %v", got)
	}
	if got := (Presence{ConfirmMs: 800}).ConfirmWindow(); got != 800*time.Millisecond {
		t.Fatalf("configured confirm = %v", got)
	}
}

func TestNewEnvLoadsPresenceSection(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{"presence":{"enabled":true,"category":"callsvc-presence-stream","confirmMs":1200},
		"media":{"leaveConfirmTrustDB":true}}`)
	cfg := NewEnv()
	p := cfg.Presence
	if !p.Enabled || p.Category != "callsvc-presence-stream" || p.ConfirmMs != 1200 {
		t.Fatalf("presence not loaded: %+v", p)
	}
	if !cfg.Media.LeaveConfirmTrustDB {
		t.Fatal("media.LeaveConfirmTrustDB not loaded")
	}
}

// LeaveConfirm defaults to 1.5s; an explicit setting takes precedence.
func TestMediaLeaveConfirmPerProvider(t *testing.T) {
	cases := []struct {
		m    Media
		want time.Duration
	}{
		{Media{Provider: "stream"}, 1500 * time.Millisecond},
		{Media{}, 1500 * time.Millisecond},
		{Media{Provider: "stream", LeaveConfirmMs: 3000}, 3 * time.Second},
		{Media{LeaveConfirmMs: 5000}, 5 * time.Second},
	}
	for _, tc := range cases {
		if got := tc.m.LeaveConfirm(); got != tc.want {
			t.Errorf("%+v: got %v want %v", tc.m, got, tc.want)
		}
	}
}
