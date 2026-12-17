package config

import (
	"fmt"
	"regexp"
	"strings"
)

// Validate checks the required settings at start-up (fail-fast).
//
// Why fail-fast: when these integrations are missing the API does not return errors, events are simply never delivered:
// without the Switchboard Redis every incoming call is silently lost, without the [moss] group member API validation always fails,
// yet every API returns 200 and the state machine looks healthy while users receive nothing. In the logs such a fault is
// a single warn line and is invisible to monitoring, so it can only be stopped at start-up.
//
// Required integrations are rejected at start-up in the same way as the
// fail-fast check of the Switchboard categories.
func (e Env) Validate() error {
	var missing []string
	req := func(name, value string) {
		if strings.TrimSpace(value) == "" {
			missing = append(missing, name)
		}
	}

	if p := e.Basic.PathPrefix; p != "" && (!strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/")) {
		return fmt.Errorf("basic.PathPrefix %q must start with / and not end with /", p)
	}

	req("sql.Host", e.Sql.Host)
	req("sql.Database", e.Sql.Database)
	// An empty Schema would create this service's tables in the public schema of the shared database without any error, so it must be stopped at start-up.
	req("sql.Schema", e.Sql.Schema)

	// Downlink push: if any item is missing, call events cannot be delivered.
	req("redisconfig.Host", e.RedisConfig.Host)

	// Media provider: only stream is supported (empty = stream).
	switch e.Media.ProviderName() {
	case "stream":
		req("stream.APIKey", e.Stream.APIKey)
		// The same value signs credentials and verifies webhooks; without it both paths are broken.
		req("stream.APISecret", e.Stream.APISecret)
		req("stream.CallType", e.Stream.CallType)
		req("stream.SystemUserID", e.Stream.SystemUserID)
	default:
		// A typo must not silently fall back to stream; report it at start-up.
		return fmt.Errorf("media.Provider %q unsupported (only stream is supported)", e.Media.Provider)
	}

	// The allow-all membership stub must never run in production: it would let anyone join any group call.
	// Allow list: only explicit development values may turn it on; any other value (release, a typo, an alias, empty)
	// refuses to start, so a mistyped production Env cannot silently enable the stub.
	if e.Call.StubAllowAllMembership && !e.Basic.IsDevelopment() {
		return fmt.Errorf("call.StubAllowAllMembership is only allowed when basic.Env is debug or local (got %q)", e.Basic.Env)
	}

	// Conversation service: may be missing when StubAllowAllMembership is on (integration testing only).
	if !e.Call.StubAllowAllMembership {
		req("moss.ApiBaseUrl", e.Moss.ApiBaseUrl)
		req("moss.GroupMembersPath", e.Moss.GroupMembersPath)
		req("moss.UserGroupsPath", e.Moss.UserGroupsPath)
		req("moss.ApiRequestPubkey", e.Moss.ApiRequestPubkey)
		req("moss.ApiRequestPrikey", e.Moss.ApiRequestPrikey)
		req("moss.ApiRequestToken", e.Moss.ApiRequestToken)
	}

	// Call records: a missing setting only affects the audit trail and does not block calls, so it is enforced in production only.
	if e.Basic.IsRelease() {
		req("nostr.RequestPubkey", e.Nostr.RequestPubkey)
		req("nostr.RequestPrikey", e.Nostr.RequestPrikey)
		if len(e.Nostr.Relays) == 0 {
			missing = append(missing, "nostr.relays")
		}
	}

	if len(missing) > 0 {
		return fmt.Errorf("required config missing: %s", strings.Join(missing, ", "))
	}
	// A configured but unusable private key must stop start-up: encryption with it would fail at run time, and a push
	// whose encryption fails is not sent at all (there is no plaintext fallback).
	if err := e.validateKeys(); err != nil {
		return err
	}
	return e.Presence.validate()
}

// presenceCategoryPattern: the category ends up in Redis key names and logs, so only simple characters are accepted.
var presenceCategoryPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

// validate checks only when enabled (disabled = unchanged behaviour, no new configuration required).
func (p Presence) validate() error {
	if !p.Enabled {
		return nil
	}
	cat := strings.TrimSpace(p.Category)
	switch {
	case cat == "":
		return fmt.Errorf("presence.Category required when presence.Enabled")
	case !presenceCategoryPattern.MatchString(cat):
		return fmt.Errorf("presence.Category %q invalid (letters, digits, - and _ only)", cat)
	case strings.EqualFold(cat, "callsvc"):
		// Downlink category: registering it as a service category would make Switchboard route the uplink messages that clients send to callsvc
		// to this service's presence stream as well.
		return fmt.Errorf("presence.Category must not be the downstream category %q", cat)
	case strings.HasPrefix(cat, "pre-"):
		return fmt.Errorf("presence.Category must not start with pre- (Switchboard treats it as a pre-env variant)")
	}
	if p.ConfirmMs < 0 {
		return fmt.Errorf("presence.ConfirmMs must be >= 0")
	}
	return nil
}

func (b Basic) IsRelease() bool { return b.Env == "release" }
func (b Basic) IsDebug() bool   { return b.Env == "debug" }

// IsDevelopment is true only for the explicit development values (debug / local); any other value counts as non-development.
func (b Basic) IsDevelopment() bool { return b.Env == "debug" || b.Env == "local" }

// OptionalGaps lists the **optional** integrations that are not configured: the service still starts, but the matching feature degrades silently.
// Precisely because no error is raised they must be visible in the start-up log after a deployment
// (a missing PushServiceBaseUrl can go unnoticed for a long time: calls still work, only offline devices never ring).
func (e Env) OptionalGaps() []string {
	var gaps []string
	opt := func(name, value, effect string) {
		if strings.TrimSpace(value) == "" {
			gaps = append(gaps, name+"("+effect+")")
		}
	}
	opt("moss.PushServiceBaseUrl", e.Moss.PushServiceBaseUrl, "offline push is not sent, offline devices are not queried")
	opt("moss.PushMessagePath", e.Moss.PushMessagePath, "incoming / missed call push is not sent")
	opt("moss.PushCancelVoipPath", e.Moss.PushCancelVoipPath, "cancel push is not sent")
	opt("moss.UserGroupsGenKey", e.Moss.UserGroupsGenKey, "group call records cannot be published")
	opt("moss.EphemeralPath", e.Moss.EphemeralPath, "burn-after-reading has no effect")
	opt("i18n.BaseUrl", e.I18n.BaseUrl, "text events carry only the key")
	opt("basic.MosaviServiceNsec", e.Basic.MosaviServiceNsec, "encrypted transport is not enabled")
	return gaps
}
