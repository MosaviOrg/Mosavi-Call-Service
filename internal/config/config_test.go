package config

import (
	"testing"
)

func enableTestConfig(t *testing.T) {
	t.Helper()
	t.Setenv("CALLSVC_TEST_DB_HOST", "127.0.0.1")
	for _, key := range []string{
		"CALLSVC_SQL_PASSWORD",
		"CALLSVC_REDISCONFIG_PASSWORD", "CALLSVC_NOSTR_REQUESTPRIKEY",
		"CALLSVC_MOSS_APIREQUESTPRIKEY", "CALLSVC_MOSS_APIREQUESTTOKEN",
		"CALLSVC_STREAM_APISECRET",
	} {
		t.Setenv(key, "")
	}
}

func TestNewEnvLoadsSecretsManagerJSON(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{
		"basic": {"env": "release", "httpAddress": "0.0.0.0:80"},
		"sql": {"host": "secret-db", "user": "callsvc", "password": "db-secret", "database": "calls", "port": 5432, "schema": "callsvc"},
		"redisConfig": {"host": "secret-redis", "port": 6379, "password": "redis-secret", "switchboardDB": 3, "tls": true},
		"stream": {"apiKey": "stream-key", "apiSecret": "stream-secret"},
		"call": {"notAlertedHintWindowSec": 3600}
	}`)

	cfg := NewEnv()
	if cfg.Call.NotAlertedHintWindowSec != 3600 {
		t.Fatalf("call.notAlertedHintWindowSec not loaded from ENV_CONTENTS: %+v", cfg.Call)
	}
	if cfg.Basic.Env != "release" || cfg.Basic.HttpAddress != "0.0.0.0:80" {
		t.Fatalf("basic config not loaded from ENV_CONTENTS: %+v", cfg.Basic)
	}
	if cfg.Sql.Password != "db-secret" || cfg.Stream.APIKey != "stream-key" || cfg.Stream.APISecret != "stream-secret" {
		t.Fatalf("secret config not loaded: sql=%q stream=%q streamSecret=%q", cfg.Sql.Password, cfg.Stream.APIKey, cfg.Stream.APISecret)
	}
	if cfg.RedisConfig.Host != "secret-redis" || cfg.RedisConfig.SwitchboardDB != 3 || !cfg.RedisConfig.TLS {
		t.Fatalf("redisConfig not loaded from ENV_CONTENTS: %+v", cfg.RedisConfig)
	}
}

func TestNewEnvExplicitVariableOverridesSecretsManagerJSON(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{"stream":{"apiSecret":"secret-value"}}`)
	t.Setenv("CALLSVC_STREAM_APISECRET", "explicit-override")

	if got := NewEnv().Stream.APISecret; got != "explicit-override" {
		t.Fatalf("CALLSVC_STREAM_APISECRET override = %q", got)
	}
}

func TestNewEnvRejectsInvalidSecretsManagerJSON(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{not-json}`)

	defer func() {
		if recover() == nil {
			t.Fatal("invalid ENV_CONTENTS must fail fast")
		}
	}()
	_ = NewEnv()
}

// Switch "always VoIP for iOS incoming calls": off by default; the environment variable takes precedence over ENV_CONTENTS; a non-boolean value fails start-up.
func TestNewEnvPushIOSAlwaysVoipFromEnvVar(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{"moss":{}}`)
	if NewEnv().Moss.PushIOSAlwaysVoip {
		t.Fatal("PushIOSAlwaysVoip must default to false")
	}

	t.Setenv("ENV_CONTENTS", `{"moss":{"pushIOSAlwaysVoip":true}}`)
	t.Setenv("CALLSVC_MOSS_PUSHIOSALWAYSVOIP", "false")
	if NewEnv().Moss.PushIOSAlwaysVoip {
		t.Fatal("env var must override ENV_CONTENTS")
	}

	t.Setenv("CALLSVC_MOSS_PUSHIOSALWAYSVOIP", "true")
	if !NewEnv().Moss.PushIOSAlwaysVoip {
		t.Fatal("CALLSVC_MOSS_PUSHIOSALWAYSVOIP=true not applied")
	}

	t.Setenv("CALLSVC_MOSS_PUSHIOSALWAYSVOIP", "on")
	defer func() {
		if recover() == nil {
			t.Fatal("invalid CALLSVC_MOSS_PUSHIOSALWAYSVOIP must fail fast")
		}
	}()
	_ = NewEnv()
}

// The three i18n settings accept both the sectioned spelling of this repository and the flat key names of the channel service.
//
// Operators copying configuration between the two services tend to copy the channel service's I18nBaseUrl/...; this service uses an [i18n] section,
// so copying it as is silently has no effect, with the only symptom being that toastText is never sent, which is very costly to diagnose.
func TestNewEnvAcceptsBothI18nKeyShapes(t *testing.T) {
	enableTestConfig(t)
	const url = "http://cms.internal:8007"

	t.Setenv("ENV_CONTENTS", `{"i18n":{"baseUrl":"`+url+`","refreshInterval":"5m","cacheFile":"a.json"}}`)
	if got := NewEnv(); got.I18n.BaseUrl != url || got.I18n.RefreshInterval != "5m" || got.I18n.CacheFile != "a.json" {
		t.Fatalf("sectioned spelling not applied: %+v", got.I18n)
	}

	t.Setenv("ENV_CONTENTS", `{"I18nBaseUrl":"`+url+`","I18nRefreshInterval":"10m","I18nCacheFile":"b.json"}`)
	if got := NewEnv(); got.I18n.BaseUrl != url || got.I18n.RefreshInterval != "10m" || got.I18n.CacheFile != "b.json" {
		t.Fatalf("flat key names of the channel service not applied: %+v", got.I18n)
	}
}

// Switch "skip the cancel for already-awake iOS devices": off by default; the environment variable takes precedence over ENV_CONTENTS.
func TestNewEnvPushIOSCancelSkipAwakeFromEnvVar(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{"moss":{}}`)
	if NewEnv().Moss.PushIOSCancelSkipAwake {
		t.Fatal("PushIOSCancelSkipAwake must default to false")
	}

	t.Setenv("ENV_CONTENTS", `{"moss":{"pushIOSCancelSkipAwake":true}}`)
	t.Setenv("CALLSVC_MOSS_PUSHIOSCANCELSKIPAWAKE", "false")
	if NewEnv().Moss.PushIOSCancelSkipAwake {
		t.Fatal("env var must override ENV_CONTENTS")
	}

	t.Setenv("CALLSVC_MOSS_PUSHIOSCANCELSKIPAWAKE", "true")
	if !NewEnv().Moss.PushIOSCancelSkipAwake {
		t.Fatal("CALLSVC_MOSS_PUSHIOSCANCELSKIPAWAKE=true not applied")
	}
}

// The server-side entry point of the push service: empty by default (PushMessagePath is used); the environment variable takes
// precedence over ENV_CONTENTS, is trimmed, and an empty value restores the default.
func TestNewEnvPushInternalMessagePathFromEnvVar(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{"moss":{"pushMessagePath":"/pushMessage"}}`)
	if got := NewEnv().Moss.PushInternalMessagePath; got != "" {
		t.Fatalf("PushInternalMessagePath must default to empty, got %q", got)
	}

	t.Setenv("ENV_CONTENTS", `{"moss":{"pushInternalMessagePath":"/from-contents"}}`)
	if got := NewEnv().Moss.PushInternalMessagePath; got != "/from-contents" {
		t.Fatalf("ENV_CONTENTS value not applied, got %q", got)
	}

	t.Setenv("CALLSVC_MOSS_PUSHINTERNALMESSAGEPATH", " /internal/pushMessage ")
	if got := NewEnv().Moss.PushInternalMessagePath; got != "/internal/pushMessage" {
		t.Fatalf("env var must override ENV_CONTENTS (trimmed), got %q", got)
	}

	t.Setenv("CALLSVC_MOSS_PUSHINTERNALMESSAGEPATH", "")
	if got := NewEnv().Moss.PushInternalMessagePath; got != "" {
		t.Fatalf("empty env var must reset to default, got %q", got)
	}
}

func TestNewEnvHttpAddressDefaultsToLoopback(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{"basic": {"env": "release"}}`)
	if got := NewEnv().Basic.HttpAddress; got != "127.0.0.1:8080" {
		t.Fatalf("empty httpAddress: got %q, want loopback default %q", got, DefaultHttpAddress)
	}
}
