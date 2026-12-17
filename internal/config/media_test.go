package config

import (
	"strings"
	"testing"
	"time"
)

// A missing [media] section, empty values, and case / whitespace differences must all resolve to stream.
func TestMediaProviderNameDefaultsToStream(t *testing.T) {
	for in, want := range map[string]string{"": "stream", "  ": "stream", "Stream": "stream", " STREAM ": "stream"} {
		if got := (Media{Provider: in}).ProviderName(); got != want {
			t.Errorf("ProviderName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNewEnvLoadsStreamSection(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{
		"media": {"provider": "stream", "presenceGraceSec": 30},
		"stream": {"apiKey": "k", "apiSecret": "stream-secret", "callType": "my_call", "systemUserID": "callsvc"}
	}`)
	cfg := NewEnv()
	if cfg.Media.ProviderName() != "stream" || cfg.Media.PresenceGraceSec != 30 {
		t.Fatalf("media not loaded: %+v", cfg.Media)
	}
	if cfg.Stream.APIKey != "k" || cfg.Stream.APISecret != "stream-secret" || cfg.Stream.CallType != "my_call" || cfg.Stream.SystemUserID != "callsvc" {
		t.Fatalf("stream not loaded: key=%q type=%q sys=%q secretSet=%v", cfg.Stream.APIKey, cfg.Stream.CallType, cfg.Stream.SystemUserID, cfg.Stream.APISecret != "")
	}
}

// Secret fields: CALLSVC_* environment variables override the values injected by the secret store.
func TestNewEnvMediaSecretsOverridableByEnv(t *testing.T) {
	enableTestConfig(t)
	t.Setenv("ENV_CONTENTS", `{"stream":{"apiSecret":"from-json"}}`)
	t.Setenv("CALLSVC_STREAM_APISECRET", "env-stream")
	cfg := NewEnv()
	if cfg.Stream.APISecret != "env-stream" {
		t.Fatal("CALLSVC_STREAM_APISECRET override not applied")
	}
}

func validBase() Env {
	var e Env
	e.Sql = DB{Host: "h", Database: "d", Schema: "s"}
	e.RedisConfig.Host = "r"
	// The membership stub is allowed only with a development Env (see TestValidateStubAllowAllMembershipEnv).
	e.Basic.Env = "debug"
	e.Call.StubAllowAllMembership = true
	return e
}

// validStream is a complete Stream configuration.
func validStream() Stream {
	return Stream{APIKey: "k", APISecret: "s", CallType: "my_call", SystemUserID: "sys"}
}

// Only stream is supported: an empty value means stream and requires its configuration to be complete; any other value (including typos) fails at start-up.
func TestValidateMediaProvider(t *testing.T) {
	cases := []struct {
		name    string
		mut     func(*Env)
		wantErr string // empty = expected to pass
	}{
		{"default requires stream keys", func(e *Env) {}, "stream.APIKey"},
		{"default ok", func(e *Env) { e.Stream = validStream() }, ""},
		{"stream missing", func(e *Env) { e.Media.Provider = "stream" }, "stream.APISecret"},
		{"stream ok", func(e *Env) {
			e.Media.Provider = "stream"
			e.Stream = validStream()
		}, ""},
		{"other provider rejected", func(e *Env) {
			e.Media.Provider = "other"
			e.Stream = validStream()
		}, "unsupported"},
		{"typo rejected", func(e *Env) { e.Media.Provider = "steam" }, "unsupported"},
	}
	for _, c := range cases {
		e := validBase()
		c.mut(&e)
		err := e.Validate()
		switch {
		case c.wantErr == "" && err != nil:
			t.Errorf("%s: unexpected error %v", c.name, err)
		case c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)):
			t.Errorf("%s: want error containing %q, got %v", c.name, c.wantErr, err)
		}
	}
}

func TestValidatePathPrefix(t *testing.T) {
	cases := []struct {
		prefix  string
		wantErr bool
	}{
		{"", false},
		{"/chat-callsvc-stream", false},
		{"chat-callsvc-stream", true},
		{"/chat-callsvc-stream/", true},
	}
	for _, c := range cases {
		e := validBase()
		e.Stream = validStream()
		e.Basic.PathPrefix = c.prefix
		err := e.Validate()
		if (err != nil) != c.wantErr {
			t.Errorf("prefix %q: wantErr=%v, got %v", c.prefix, c.wantErr, err)
		}
	}
}

// Delayed verification of the joined-hint: default 1500ms; an explicit positive value overrides it, a negative value forces synchronous verification.
func TestHintVerifyDelayDefaults(t *testing.T) {
	for _, tc := range []struct {
		m    Media
		want time.Duration
	}{
		{Media{}, 1500 * time.Millisecond},
		{Media{Provider: "Stream"}, 1500 * time.Millisecond},
		{Media{Provider: "stream", HintVerifyDelayMs: 800}, 800 * time.Millisecond},
		{Media{Provider: "stream", HintVerifyDelayMs: -1}, 0},
		{Media{HintVerifyDelayMs: 300}, 300 * time.Millisecond},
	} {
		if got := tc.m.HintVerifyDelay(); got != tc.want {
			t.Errorf("%+v: HintVerifyDelay = %v, want %v", tc.m, got, tc.want)
		}
	}
}

// The allow-all membership stub is allowed only with an explicit development value (debug / local); release, production aliases,
// different case and an empty value all fail at start-up. With the stub off, Env does not matter for this check.
func TestValidateStubAllowAllMembershipEnv(t *testing.T) {
	cases := []struct {
		env  string
		stub bool
		ok   bool
	}{
		{"debug", true, true},
		{"local", true, true},
		{"release", true, false},
		{"Release", true, false},
		{"production", true, false},
		{"Debug", true, false},
		{"", true, false},
		{"production", false, true},
		{"release", false, true},
	}
	for _, c := range cases {
		e := validBase()
		e.Stream = validStream()
		e.Basic.Env = c.env
		e.Call.StubAllowAllMembership = c.stub
		if !c.stub {
			e.Moss = Moss{ApiBaseUrl: "u", GroupMembersPath: "g", UserGroupsPath: "ug",
				ApiRequestPubkey: "pk", ApiRequestPrikey: "sk", ApiRequestToken: "tk"}
			e.Nostr.RequestPubkey, e.Nostr.RequestPrikey = "npk", testPrivateKey
			e.Nostr.Relays = []string{"wss://relay.example"}
		}
		err := e.Validate()
		switch {
		case c.ok && err != nil:
			t.Errorf("env=%q stub=%v: unexpected error %v", c.env, c.stub, err)
		case !c.ok && (err == nil || !strings.Contains(err.Error(), "StubAllowAllMembership")):
			t.Errorf("env=%q stub=%v: want StubAllowAllMembership error, got %v", c.env, c.stub, err)
		}
	}
}
