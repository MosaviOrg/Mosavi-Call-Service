package config

import "testing"

// The log level: CALLSVC_BASIC_LOGLEVEL wins, then LOG_LEVEL, then basic.logLevel; blank variables are ignored.
func TestNewEnvLogLevelFromEnvironment(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{"basic":{"logLevel":"warn"}}`)

	t.Setenv("CALLSVC_BASIC_LOGLEVEL", "")
	t.Setenv("LOG_LEVEL", "")
	if got := NewEnv().Basic.LogLevel; got != "warn" {
		t.Fatalf("no variable: want the configured warn, got %q", got)
	}

	t.Setenv("LOG_LEVEL", " debug ")
	if got := NewEnv().Basic.LogLevel; got != "debug" {
		t.Fatalf("LOG_LEVEL=debug: got %q", got)
	}

	t.Setenv("CALLSVC_BASIC_LOGLEVEL", "error")
	if got := NewEnv().Basic.LogLevel; got != "error" {
		t.Fatalf("CALLSVC_BASIC_LOGLEVEL must win over LOG_LEVEL: got %q", got)
	}

	t.Setenv("ENV_CONTENTS", `{"basic":{}}`)
	t.Setenv("CALLSVC_BASIC_LOGLEVEL", "")
	if got := NewEnv().Basic.LogLevel; got != "debug" {
		t.Fatalf("LOG_LEVEL without a configured level: got %q", got)
	}
}
