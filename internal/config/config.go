// Package config loads the configuration, preferring the ENV_CONTENTS (JSON) environment variable injected by the runtime platform,
// and falling back to env.toml for local development.
// Secret fields can be overridden by environment variables (prefix CALLSVC_, levels joined by underscores, e.g. CALLSVC_STREAM_APISECRET).
package config

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/viper"
)

var EnvConfig = Env{}

// Test-time DB environment variables.
// Setting any of them means "test time": env.toml may be missing, and these variables fill the Sql section directly.
// They are not set in production, so the logic is transparent there.
var testDBEnvVars = []string{
	"CALLSVC_TEST_DB_HOST",
	"CALLSVC_TEST_DB_PORT",
	"CALLSVC_TEST_DB_USER",
	"CALLSVC_TEST_DB_PASSWORD",
	"CALLSVC_TEST_DB_DATABASE",
	"CALLSVC_TEST_DB_SCHEMA",
}

func isTestEnvActive() bool {
	for _, k := range testDBEnvVars {
		if os.Getenv(k) != "" {
			return true
		}
	}
	return false
}

func applyTestEnvOverride(c *Env) {
	if !isTestEnvActive() {
		return
	}
	if v := os.Getenv("CALLSVC_TEST_DB_HOST"); v != "" {
		c.Sql.Host = v
	}
	if v := os.Getenv("CALLSVC_TEST_DB_PORT"); v != "" {
		if p, err := strconv.ParseUint(v, 10, 32); err == nil {
			c.Sql.Port = uint(p)
		}
	}
	if v := os.Getenv("CALLSVC_TEST_DB_USER"); v != "" {
		c.Sql.User = v
	}
	if v := os.Getenv("CALLSVC_TEST_DB_PASSWORD"); v != "" {
		c.Sql.Password = v
	}
	if v := os.Getenv("CALLSVC_TEST_DB_DATABASE"); v != "" {
		c.Sql.Database = v
	}
	if v := os.Getenv("CALLSVC_TEST_DB_SCHEMA"); v != "" {
		c.Sql.Schema = v
	}
	if c.Sql.SSLMode == "" {
		c.Sql.SSLMode = "disable"
	}
	if c.Sql.Timezone == "" {
		c.Sql.Timezone = "UTC"
	}
}

type Env struct {
	Basic       Basic
	Sql         DB
	RedisConfig RedisConfig
	Moss        Moss
	Nostr       Nostr
	Media       Media
	Stream      Stream
	Call        Call
	I18n        I18n
	Presence    Presence
}

// Presence configures consuming the device-offline presence events of Switchboard to end a 1v1 call quickly.
//
// Presence events are consumed from the stream gwsvc:stream:<Category> through go-common svcstream (in RedisConfig.SwitchboardDB).
//
// **Disabled by default**: with Enabled=false no category is registered with Switchboard and no message is consumed,
// which is identical to the behaviour without this feature, so the same image deployed elsewhere changes nothing without configuration.
//
// Semantics once enabled: if a device in a call goes offline for any reason (process killed / network lost / WS read timeout) and
// the same device does not reconnect within ConfirmMs, the 1v1 call is ended, regardless of whether the media side still shows it in the room.
type Presence struct {
	Enabled bool
	// Category is the service category this deployment registers with Switchboard (it must differ per deployment).
	// Switchboard delivers each presence event once per category and the instances of the category compete for it, so if two deployments
	// share a category, each presence event reaches only one of them and the calls of the other never receive it.
	// It must not be the downlink category "callsvc" (used for client distribution), and must not start with "pre-" (Switchboard would
	// treat it as a pre-environment variant and change the environment filtering of presence).
	Category string
	// ConfirmMs is the confirmation window (milliseconds) to wait for the same device to reconnect after an offline event; 0 = default 1500.
	// The window is added on top of the 1s offline debounce of Switchboard itself.
	ConfirmMs int
}

// ConfirmWindow returns the offline confirmation window (0 means the default 1.5s).
func (p Presence) ConfirmWindow() time.Duration {
	if p.ConfirmMs > 0 {
		return time.Duration(p.ConfirmMs) * time.Millisecond
	}
	return 1500 * time.Millisecond
}

// I18n configures the multi-language text (cms bundle). An empty BaseUrl disables it: downlink text events carry only a
// toastKey and the client renders it from its local text table, as before this integration.
type I18n struct {
	// BaseUrl is the base URL of the cms bundle API (without the path; go-common appends /moss/api/v1/i18n/bundle).
	BaseUrl string
	// RefreshInterval is the snapshot refresh period in time.ParseDuration format (e.g. "5m"); empty = go-common default 5m.
	RefreshInterval string
	// CacheFile is the local cache fallback path (written atomically on each successful refresh, preloaded at start-up); empty = no file cache.
	// The directory must already exist; a bare file name in the working directory is recommended.
	CacheFile string
}

type Basic struct {
	// Env: debug / release (local also counts as a development value; it only affects the start-up check of call.StubAllowAllMembership)
	Env string
	// LogLevel: debug / info / warn / error; empty = info. Environment variables CALLSVC_BASIC_LOGLEVEL and then LOG_LEVEL
	// override it.
	LogLevel string
	// HttpAddress is the listen address. Empty = DefaultHttpAddress (loopback only): the service trusts the Pubkey header,
	// so any other address must be isolated at the network level (README "Network exposure").
	HttpAddress string
	// MosaviServiceNsec is the server private key (hex), used for NIP-44 decryption of requests / encryption of responses in encrypted transport.
	// The field name matches the channel service, so both services can share the same key and operating procedure.
	//
	// Empty = **encrypted transport disabled**: plaintext requests are still handled, but requests carrying x-content-ek are rejected
	// (without a key they cannot be decrypted, and an explicit error is better than silently treating them as plaintext). A warning is logged once at start-up.
	// Must never be logged.
	MosaviServiceNsec string
	// PathPrefix is the path prefix under which all routes (/api/v1, webhooks, /health) are mounted; the default is empty (no prefix).
	// Use case: deployments where a load balancer forwards by path directly, without a gateway stripping the prefix
	// (e.g. "/callsvc"). A load balancer cannot rewrite paths, so the service mounts itself under the prefix.
	// Form "/xxx": starts with / and does not end with / (checked by Validate).
	PathPrefix string
}

// DB holds the structured connection parameters; the DSN is assembled by infra.buildDSN
// (the field names Database / Schema follow the keys of the [sql] section of env.toml).
//
// Field names must match the keys of env.toml **literally**: mapstructure silently drops keys it cannot match,
// so renaming one side only produces no error, just zero values. Schema is especially dangerous, see below.
type DB struct {
	Host     string
	User     string
	Password string
	Database string
	Port     uint
	SSLMode  string
	Timezone string
	// Schema is the Postgres schema holding this service's tables (applied as the DSN search_path).
	// Empty = public: because ent runs Schema.Create at start-up, an empty value would create this service's tables
	// directly in the public schema of the shared database, without any error. It is therefore required in Validate.
	Schema string
}

// RedisConfig connects to the Redis database of Switchboard and the ws-gateway (SwitchboardDB): downlink events are written to the
// ws-gateway shard streams (go-common pushstream; unrelated to the [stream] media platform), per-device online queries read the
// Switchboard connection keys (switchboard:pubkey / switchboard:conn), and [presence] is consumed through go-common svcstream.
// Apart from short-lived marks with a TTL (the VoIP marks callsvc:voip-rung:* and friends used to filter cancel recipients, the
// "callee was not alerted" device reports callsvc:ring-not-alerted:<callId> and their per-pair rate limit
// callsvc:ring-not-alerted-hint:<caller>:<callee>), this service does not store business data in Redis; durable facts such as
// the call state live only in PostgreSQL.
type RedisConfig struct {
	Host     string
	Port     int
	Password string
	// SwitchboardDB is the database number shared with Switchboard and the ws-gateway; it must match both sides.
	SwitchboardDB int
	TLS           bool
}

// Nostr call-record publishing (docs/push-events.md, Relay-001/002).
// The key pair is the same one used to sign the [moss] API requests.
type Nostr struct {
	// RequestPubkey is used directly as event.PubKey (it is not derived from the private key).
	RequestPubkey string
	// RequestPrikey is the signing private key of the event. Must never be logged.
	RequestPrikey string
	// Relays are the publish targets; with several relays each one is published to in turn and the errors are aggregated (no fail-fast).
	Relays []string `mapstructure:"relays"`
	// When ConnTimeoutSec / PublishTimeoutSec are empty the nostrDefault* constants are used.
	ConnTimeoutSec    int
	PublishTimeoutSec int
}

// Moss configures access to the conversation APIs (group members, groups of a user and burn-after-reading settings,
// served by Mosavi-Api-Service; group gen pubkey) and to the push service (offline wake-up push).
// Secret fields must never be logged or stored in repository files.
type Moss struct {
	// ApiBaseUrl is the base URL of the GET-style query APIs (group members / user groups / gen-pubkey / ephemeral).
	ApiBaseUrl string

	GroupMembersPath string
	UserGroupsPath   string
	UserGroupsGenKey string
	EphemeralPath    string

	// PushMessagePath is the regular data push; PushCancelVoipPath is the VoIP channel push.
	PushMessagePath    string
	PushCancelVoipPath string
	// When PushInternalMessagePath is non-empty, the incoming-call (Push-001) and missed-call (Push-003) notifications are sent to this
	// server-side entry point of the push service instead (for example /internal/pushMessage). The request body is the same as for
	// PushMessagePath; a push service may treat calls arriving on its server-side entry point differently from its public entry
	// point (for example letting incoming calls through do-not-disturb, which a public, client-reachable entry point cannot be trusted with).
	// Empty = use PushMessagePath. Do not set it before the push service serves that path, otherwise incoming-call / missed-call pushes fail with 404.
	// Can be set through the environment variable CALLSVC_MOSS_PUSHINTERNALMESSAGEPATH, which takes precedence over ENV_CONTENTS when set.
	PushInternalMessagePath string

	// PushServiceBaseUrl is the base URL of the push service's **service-to-service entry** (internal load balancer, direct connection,
	// bypassing the public reverse proxy): incoming-call / cancel pushes and device queries all use it. Empty = no offline push is sent and offline devices cannot be queried
	// (the ring-status hint is then never given). An empty PushQueryDevicesPath means /queryDevices.
	PushServiceBaseUrl   string
	PushQueryDevicesPath string

	// With PushIOSAlwaysVoip = true the incoming-call VoIP push no longer excludes iOS devices that are "currently online over WS" (the cancel is sent as well, to pair with the call):
	// when an iOS app goes to the background / lock screen its process is suspended while the WS connection is still registered at the gateway and counted as online, so a WS frame alone never wakes the call.
	// Android devices and devices whose platform cannot be determined are still excluded when online. Default false = existing behaviour.
	// Can be set through the environment variable CALLSVC_MOSS_PUSHIOSALWAYSVOIP, which takes precedence over ENV_CONTENTS when set.
	PushIOSAlwaysVoip bool
	// With PushIOSCancelSkipAwake = true (and PushIOSAlwaysVoip on), the cancel VoIP push is not sent to iOS devices that "fetched the active snapshot
	// (GET /calls/active) after the incoming call and are still online": their app is already awake and JS is running, and the incoming-call UI is dismissed through the WS call.end;
	// a cancel VoIP push arriving later must report to CallKit again as iOS requires, which makes the incoming-call UI flash once more. Default false = existing behaviour (cancel is sent in pair).
	// Can be set through the environment variable CALLSVC_MOSS_PUSHIOSCANCELSKIPAWAKE, which takes precedence over ENV_CONTENTS when set.
	PushIOSCancelSkipAwake bool

	ApiRequestPubkey string
	ApiRequestPrikey string
	ApiRequestToken  string

	// TimeoutSec is the HTTP timeout in seconds; empty = default.
	TimeoutSec int
	// MemberCacheTTLSec is the TTL (seconds) of the group member / user group cache; empty = default.
	// Creating a group call validates the initiator and all invitees at once; without a cache the same query would be issued N times.
	MemberCacheTTLSec int
}

// Media selects the media provider.
type Media struct {
	// Provider: only stream is supported, empty = stream; any other value fails validation at start-up.
	Provider string
	// PresenceGraceSec overrides model/call.Timers.PresenceGrace (seconds), 0 = default 90s.
	// Eventual-consistency delay of the snapshot; tune it per deployment.
	PresenceGraceSec int
	// SnapshotGiveUpSec overrides Timers.SnapshotGiveUp (seconds), 0 = default 60s: how long the provider queries of the final judgement
	// may keep failing after the original deadline before the call falls back to the terminal state provider_unavailable.
	SnapshotGiveUpSec int
	// HintVerifyDelayMs is the delay (milliseconds) before a joined-hint is verified. 0 = default 1500ms,
	// a negative value = force synchronous verification.
	// The Stream joined webhook usually arrives about 0.3s after the client joined callback, so synchronous verification
	// (two outbound calls: GetCall + QueryCallParticipants) is mostly wasted; verification happens only if the call has still not advanced when the delay expires.
	HintVerifyDelayMs int
	// LeaveConfirmMs overrides Timers.LeaveConfirm (milliseconds), 0 = default (see LeaveConfirm()):
	// the confirmation window in which one party of a 1v1 call that left the room may come back (session replacement / reconnect); when it expires the snapshot decides.
	// **Lowering it risks wrongly hanging up**: when the network to Stream drops for 15-30s the SFU first decides the user left and only rejoins after the network recovers, so the gap between leaving and coming back
	// can be several seconds.
	LeaveConfirmMs int
	// With LeaveConfirmScanOnly = true no in-process precise timer is set and only the 5s periodic scan makes the final judgement (the earlier behaviour).
	// Default false: when the leave confirmation expires the final judgement is triggered on this instance, saving the 0-5s wait of the scan period.
	LeaveConfirmScanOnly bool
	// With LeaveConfirmTrustDB = true, when the leave confirmation expires and the database already records that an expected participant left (a LEFT interval)
	// and no session is still JOINED, the call is judged from the database **without querying the provider snapshot** (saves about 0.7s of Stream time).
	// Cost: if the participant who left has actually rejoined but the joined webhook / hint has not yet been persisted,
	// the snapshot could have saved the call but now it is ended. Default false (the snapshot is queried).
	LeaveConfirmTrustDB bool
}

// LeaveConfirm returns the 1v1 leave confirmation window: the configured value if LeaveConfirmMs > 0; otherwise 1.5s.
func (m Media) LeaveConfirm() time.Duration {
	if m.LeaveConfirmMs > 0 {
		return time.Duration(m.LeaveConfirmMs) * time.Millisecond
	}
	return 1500 * time.Millisecond
}

// HintVerifyDelay returns the delay before a joined-hint is verified (0 = verify synchronously).
func (m Media) HintVerifyDelay() time.Duration {
	switch {
	case m.HintVerifyDelayMs < 0:
		return 0
	case m.HintVerifyDelayMs > 0:
		return time.Duration(m.HintVerifyDelayMs) * time.Millisecond
	}
	return 1500 * time.Millisecond
}

// ProviderName returns the normalized provider name (empty means stream; case and whitespace insensitive).
func (m Media) ProviderName() string {
	p := strings.ToLower(strings.TrimSpace(m.Provider))
	if p == "" {
		return "stream"
	}
	return p
}

// Stream configures access to Stream Video. Credentials are signed locally with HS256 (key = APISecret),
// and webhooks are verified by HMAC with APISecret as well: both use the same value, which is determined by the Stream application.
type Stream struct {
	// APIKey is a public value (it is sent to clients through mediaConfig), not a secret.
	APIKey string
	// APISecret is used both to sign credentials and to verify webhooks. Must never be logged.
	APISecret string
	// CallType is a call type created beforehand on the Stream side (e.g. my_call); permissions and audio / video defaults are configured there.
	CallType string
	// SystemUserID is the created_by_id used when creating a room (a server identity, not a real user).
	SystemUserID string
	// An empty APIBase uses the SDK default (https://chat.stream-io-api.com); tests point it at httptest.
	APIBase string
}

type Call struct {
	GroupMax int
	// StubAllowAllMembership is for integration testing only: it allows the group membership check while the conversation service is not wired.
	// It may only be turned on when basic.Env is debug or local; with any other value the service refuses to start (validate.go).
	StubAllowAllMembership bool
	// NotAlertedHintWindowSec is the rate-limit window (seconds) of the calleeNotAlerted mark on the caller's call.end (the callee was not
	// alerted of the incoming call); 0 = default 86400 (24h). Within the window the mark is sent at most once per caller -> callee pair
	// (per direction), so that calling someone repeatedly cannot be used to probe whether they turned on do-not-disturb.
	NotAlertedHintWindowSec int
}

// DefaultHttpAddress is the listen address used when basic.httpAddress is empty. Loopback only, because the service
// trusts the Pubkey header set by the Mosavi gateway (an empty address would otherwise mean ":http" on every interface).
const DefaultHttpAddress = "127.0.0.1:8080"

// NewEnv loads the configuration and panics when it cannot (tests); the server uses LoadEnv and stops with one FATAL line.
func NewEnv() Env {
	cfg, err := LoadEnv()
	if err != nil {
		panic(err.Error())
	}
	return cfg
}

// applyLogLevelEnv sets Basic.LogLevel from the environment: CALLSVC_BASIC_LOGLEVEL (this service's own variable) wins,
// then LOG_LEVEL (the variable every service of the stack accepts); blank values are ignored.
func applyLogLevelEnv(b *Basic) {
	for _, name := range []string{"CALLSVC_BASIC_LOGLEVEL", "LOG_LEVEL"} {
		if s := strings.TrimSpace(os.Getenv(name)); s != "" {
			b.LogLevel = s
			return
		}
	}
}

// LoadEnv loads and validates the configuration. The error texts name the failed step and never a secret value.
func LoadEnv() (Env, error) {
	v := viper.New()
	v.SetEnvPrefix("CALLSVC")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	if envContents := strings.TrimSpace(os.Getenv("ENV_CONTENTS")); envContents != "" {
		// The platform injects the whole JSON through the environment. It is parsed directly from memory, so the secret
		// is never written to an image layer or the container file system.
		v.SetConfigType("json")
		if err := v.ReadConfig(strings.NewReader(envContents)); err != nil {
			return Env{}, errors.New("read ENV_CONTENTS failed: " + err.Error())
		}
	} else {
		v.SetConfigFile("env.toml")
		if err := v.ReadInConfig(); err != nil {
			// At test time env.toml may be missing (CALLSVC_TEST_DB_* fills the Sql section).
			if !isTestEnvActive() {
				return Env{}, errors.New("read env.toml failed: " + err.Error())
			}
		}
	}

	var cfg Env
	if err := v.Unmarshal(&cfg); err != nil {
		return Env{}, errors.New("unmarshal env config failed: " + err.Error())
	}
	applyLogLevelEnv(&cfg.Basic)
	// Environment variable overrides (viper Unmarshal does not honour AutomaticEnv, so secret fields are filled back explicitly).
	if s := v.GetString("stream.apisecret"); s != "" {
		cfg.Stream.APISecret = s
	}
	if s := v.GetString("sql.password"); s != "" {
		cfg.Sql.Password = s
	}
	if s := v.GetString("redisconfig.password"); s != "" {
		cfg.RedisConfig.Password = s
	}
	if s := v.GetString("nostr.requestprikey"); s != "" {
		cfg.Nostr.RequestPrikey = s
	}
	if s := v.GetString("moss.apirequestprikey"); s != "" {
		cfg.Moss.ApiRequestPrikey = s
	}
	if s := v.GetString("moss.apirequesttoken"); s != "" {
		cfg.Moss.ApiRequestToken = s
	}
	// The three i18n settings are compatible with the **flat key names** of the channel service (I18nBaseUrl / I18nRefreshInterval /
	// I18nCacheFile). That service merges them into a single InternalConfig section, and operators copying configuration
	// between the two services tend to copy that naming; this service uses sections (BaseUrl/... under [i18n]), so copying it as is
	// silently has no effect, with no symptom other than toastText never being sent. Both spellings are accepted.
	if cfg.I18n.BaseUrl == "" {
		cfg.I18n.BaseUrl = v.GetString("i18nbaseurl")
	}
	if cfg.I18n.RefreshInterval == "" {
		cfg.I18n.RefreshInterval = v.GetString("i18nrefreshinterval")
	}
	if cfg.I18n.CacheFile == "" {
		cfg.I18n.CacheFile = v.GetString("i18ncachefile")
	}
	// The boolean switches likewise follow the environment variables; Unmarshal applies environment variables only to keys already present in ENV_CONTENTS, so they are filled back explicitly.
	if err := envBool(&cfg.Moss.PushIOSAlwaysVoip, "CALLSVC_MOSS_PUSHIOSALWAYSVOIP"); err != nil {
		return Env{}, err
	}
	if err := envBool(&cfg.Moss.PushIOSCancelSkipAwake, "CALLSVC_MOSS_PUSHIOSCANCELSKIPAWAKE"); err != nil {
		return Env{}, err
	}
	envString(&cfg.Moss.PushInternalMessagePath, "CALLSVC_MOSS_PUSHINTERNALMESSAGEPATH")
	if strings.TrimSpace(cfg.Basic.HttpAddress) == "" {
		cfg.Basic.HttpAddress = DefaultHttpAddress
	}
	applyTestEnvOverride(&cfg)
	// Exempt at test time (values are injected by the tests); in production a missing setting fails start-up, silent degradation is not allowed.
	if !isTestEnvActive() {
		if err := cfg.Validate(); err != nil {
			return Env{}, errors.New("env config invalid: " + err.Error())
		}
	}
	EnvConfig = cfg
	return EnvConfig, nil
}

// envString overrides *dst with the environment variable name (trimmed) when it exists; setting it to an empty string restores the default.
func envString(dst *string, name string) {
	if s, ok := os.LookupEnv(name); ok {
		*dst = strings.TrimSpace(s)
	}
}

// envBool overrides *dst with the environment variable name when it exists; a non-boolean value fails start-up so that a misspelled switch is not silently ignored.
func envBool(dst *bool, name string) error {
	s, ok := os.LookupEnv(name)
	if !ok {
		return nil
	}
	b, err := strconv.ParseBool(strings.TrimSpace(s))
	if err != nil {
		return errors.New("invalid " + name + "=" + strconv.Quote(s) + ": " + err.Error())
	}
	*dst = b
	return nil
}
