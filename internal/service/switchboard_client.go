package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/go-redis/redis"

	"github.com/MosaviOrg/Mosavi-Go-Common/appnotice"
	commonEncrypt "github.com/MosaviOrg/Mosavi-Go-Common/encrypt"
	"github.com/MosaviOrg/Mosavi-Go-Common/pushstream"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
)

const (
	switchboardPubkeyKeyFmt = "switchboard:pubkey:%s"
	switchboardConnKeyFmt   = "switchboard:conn:%s:%s"
	// switchboardCategory is the category of this service's downlink events, by which the client dispatches.
	// A protocol constant, not configurable: it is a constant on both the Switchboard side and the client side and there is no reason for it to differ per environment,
	// and leaving it configurable would only add one more place to misconfigure.
	// Note that it is not the same thing as the existing chat-call (the legacy call service) / call-signal (the client-to-client E2E
	// pass-through channel) categories of Switchboard; do not mix them up.
	switchboardCategory = "callsvc"
)

// SwitchboardClient delivers this service's downlink events to clients through the ws-gateway shard streams (go-common
// pushstream) and reads the Switchboard connection keys for per-device online queries.
type SwitchboardClient struct {
	config           config.Env
	switchboardRedis *infra.SwitchboardRedis
}

func NewSwitchboardClient(cfg config.Env, switchboardRedis *infra.SwitchboardRedis) *SwitchboardClient {
	return &SwitchboardClient{
		config:           cfg,
		switchboardRedis: switchboardRedis,
	}
}

func (c *SwitchboardClient) category() string { return switchboardCategory }

// Enabled reports whether downlink can be delivered: the shard streams need the Switchboard Redis.
func (c *SwitchboardClient) Enabled() bool {
	return c.switchboardRedis != nil && c.switchboardRedis.Stream != nil
}

// UserAgentOf takes the User-Agent (including Language/...) of the **most recent online connection** of this pubkey,
// for rendering downlink text events in the recipient's language.
//
// When a client connects Switchboard writes the UA into the user_agent field of switchboard:conn:<pubkey>:<deviceID>
// (TTL 24s, refreshed on every ping), and the deviceID in it is exactly the same as the member of switchboard:pubkey:<pubkey>,
// so the two keys can be matched directly. deviceID has the form <uuid>_<RFC3339Nano>,
// and reverse lexicographic order means "most recent connection first": with several devices present the language of the one that connected last is taken.
//
// ⚠️ This reads an **internal key** of Switchboard with no cross-service contract guarantee: if the structure changes it silently gets nothing.
// So any anomaly returns an empty string and the caller falls back to "send only toastKey" (the same as when i18n is not connected).
func (c *SwitchboardClient) UserAgentOf(pubkey string) string {
	uas := c.DeviceUserAgents(pubkey)
	devices := make([]string, 0, len(uas))
	for device := range uas {
		devices = append(devices, device)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(devices)))
	for _, device := range devices {
		return uas[device]
	}
	return ""
}

// DeviceUserAgents returns the UA of **every device online right now** of this pubkey: connection key field (`<deviceUUID>_<connection time>`)
// -> user_agent. Connections whose UA cannot be obtained are not in the result. It uses the same internal key as UserAgentOf and likewise has no contract guarantee,
// so any anomaly returns an empty map (the device directory is left with only the push_tokens source).
func (c *SwitchboardClient) DeviceUserAgents(pubkey string) map[string]string {
	out := map[string]string{}
	if !c.Enabled() || pubkey == "" {
		return out
	}
	routes, err := c.DeviceRoutes(pubkey)
	if err != nil || len(routes) == 0 {
		return out
	}
	devices := make([]string, 0, len(routes))
	for device := range routes {
		devices = append(devices, device)
	}
	pipe := c.switchboardRedis.Client.Pipeline()
	cmds := make([]*redis.StringCmd, 0, len(devices))
	for _, device := range devices {
		cmds = append(cmds, pipe.HGet(fmt.Sprintf(switchboardConnKeyFmt, pubkey, device), "user_agent"))
	}
	_, _ = pipe.Exec() // results are taken one by one, and an overall error (e.g. some keys not existing) does not affect the rest
	for i, cmd := range cmds {
		if ua, err := cmd.Result(); err == nil && strings.TrimSpace(ua) != "" {
			out[devices[i]] = ua
		}
	}
	return out
}

// DeviceRoutes returns all connections of this pubkey **right now**: the members of switchboard:pubkey:<pubkey> (a SET that Switchboard
// writes on connection registration / deregistration, with a 5-minute TTL renewed by ping; member = `<deviceUUID>_<connection time>`).
// The map value is always empty (callers use only the key).
// Unlike DeviceUserAgents, the error **must be given to the caller** here: the presence quick end uses it to decide
// "whether the device has reconnected", and when it cannot be queried it can only give up the quick end and hand back to the media-side fallback, not treat it as offline.
func (c *SwitchboardClient) DeviceRoutes(pubkey string) (map[string]string, error) {
	if c.switchboardRedis == nil || c.switchboardRedis.Client == nil {
		return nil, fmt.Errorf("switchboard redis not configured")
	}
	devices, err := c.switchboardRedis.Client.SMembers(fmt.Sprintf(switchboardPubkeyKeyFmt, pubkey)).Result()
	if err != nil {
		return nil, err
	}
	routes := make(map[string]string, len(devices))
	for _, d := range devices {
		routes[d] = ""
	}
	return routes, nil
}

// ForwardResult is the result of one delivery. Offline are the targets that are not online in the ws-gateway registry,
// from which the caller decides whether to switch to the offline wake-up channel (Push-001..004).
//
// ⚠️ Offline means "not online at the moment of the lookup" and races with the real online status: a client may have just connected
// without the registry being updated yet, or may have just disconnected without its entry being removed yet. This race is accepted: the same
// stateVersion is allowed to arrive twice, over WS and over Push, and the client deduplicates by version; better a duplicate than a missed delivery.
type ForwardResult struct {
	Offline []string
}

// SendForward delivers a downlink event to the target pubkeys. All online devices of the target pubkey receive it.
func (c *SwitchboardClient) SendForward(ctx *apicontext.ApiContext, targetPubkeys []string, data json.RawMessage) (ForwardResult, error) {
	return c.sendForward(ctx, targetPubkeys, data, forwardOpts{})
}

// SendForwardExcludingDevice is the same as SendForward but skips all connections of the device excludeDeviceID (the device UUID)
// (the "the person's other devices" semantics: after accepting, stop the ringing on the other devices; EV-002 / EV-004).
// The gateway matches connections by the uuid part of the connection key.
func (c *SwitchboardClient) SendForwardExcludingDevice(ctx *apicontext.ApiContext, targetPubkeys []string,
	excludeDeviceID string, data json.RawMessage) (ForwardResult, error) {
	return c.sendForward(ctx, targetPubkeys, data, forwardOpts{excludeDeviceID: strings.TrimSpace(excludeDeviceID)})
}

// SendChatMessage implements appnotice.Sender (the debug endpoint POST /api/v1/debug/notice):
// it delivers a conversation notification as chat-message-notification in plaintext, and when to.DeviceID is non-empty only that device is targeted.
// Online = the target user is online right now; the gateway registry is per user, so a specified device that is not online still counts as online.
func (c *SwitchboardClient) SendChatMessage(ctx context.Context, to appnotice.Target, m appnotice.ChatMessage) (appnotice.Delivery, error) {
	if err := m.Validate(); err != nil {
		return appnotice.Delivery{}, err
	}
	data, err := json.Marshal(m)
	if err != nil {
		return appnotice.Delivery{}, err
	}
	res, err := c.sendForward(apicontext.FromContext(ctx), []string{to.Pubkey}, data,
		forwardOpts{category: appnotice.ChatMessageCategory, deviceID: strings.TrimSpace(to.DeviceID)})
	return appnotice.Delivery{Online: len(res.Offline) == 0}, err
}

// forwardOpts are the delivery options of sendForward, and the zero value = a call event (this service's category, all online devices).
type forwardOpts struct {
	// An empty category = switchboardCategory. Per-pubkey encryption is used only for this service's category (as SB encrypts by category),
	// and other categories (such as conversation notifications) send plaintext frames by their own protocol.
	category string
	// A non-empty deviceID = only that device's connections; a non-empty excludeDeviceID = skip that device's connections.
	deviceID        string
	excludeDeviceID string
}

// sendForward writes the event to the ws-gateway shard streams: pushstream.Send decides online status from the ws-gateway registry and
// writes one shard stream message for the online pubkey, and the gateway delivers the frame {category, encrypt_key?, data} unchanged.
//
//   - Encryption is per pubkey; the ciphertext differs per person, so Send is called per pubkey. When encryption fails for a pubkey nothing is
//     sent to it (no plaintext fallback, not counted as offline so no other channel is used either) and an error is returned.
//   - deviceID / excludeDeviceID are handed to the gateway to deliver only to / skip all connections of that device by uuid; the gateway registry is only at user granularity,
//     so a specified device that is not online, or one where only the excluded device is online, still counts as online.
//   - Priority critical: an encrypted frame carries no call marker, and without it the gateway would infer that it can be dropped.
//   - Offline = pubkeys that are not online in the gateway registry. A pubkey with a Redis error also counts as offline and an error is returned
//     (better one extra offline wake-up than a missed incoming call).
//   - msg_id is left empty: this layer cannot obtain callId / stateVersion.
func (c *SwitchboardClient) sendForward(ctx *apicontext.ApiContext, targetPubkeys []string,
	data json.RawMessage, opts forwardOpts) (ForwardResult, error) {
	var (
		result ForwardResult
		errs   []error
	)
	if !c.Enabled() {
		return result, fmt.Errorf("switchboard redis not configured")
	}
	if len(targetPubkeys) == 0 {
		return result, fmt.Errorf("target pubkeys empty")
	}
	category, serverPriv := c.forwardCategory(opts)
	// Failures are returned (joined) and logged once by the caller with the call id.
	seen := make(map[string]bool, len(targetPubkeys))
	for _, pk := range targetPubkeys {
		if seen[pk] {
			continue
		}
		seen[pk] = true
		payload, encryptKey := data, ""
		if serverPriv != "" {
			ct, ek, err := encryptForwardData(data, pk, serverPriv)
			if err != nil {
				// Never sent in plaintext: the event is withheld for this pubkey and the failure is reported. The library error is
				// not passed on (its text can quote key material); the server key is checked at start-up.
				errs = append(errs, fmt.Errorf("%w, not sent pubkey=%s", ErrEncryptForward, logmask.Pubkey(pk)))
				continue
			}
			payload, encryptKey = ct, ek
		}
		offline, err := pushstream.Send(ctx, c.switchboardRedis.Stream, pushstream.Forward{
			Category: category, EncryptKey: encryptKey, Data: payload, Pubkeys: []string{pk},
			DeviceID: opts.deviceID, ExcludeDeviceID: opts.excludeDeviceID, Priority: pushstream.PriorityCritical,
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("stream send pubkey=%s: %w", logmask.Pubkey(pk), err))
		}
		if err != nil || len(offline) > 0 {
			result.Offline = append(result.Offline, pk)
		}
	}
	return result, errors.Join(errs...)
}

// ErrEncryptForward marks a delivery withheld because the per-pubkey encryption failed (a server key problem).
var ErrEncryptForward = errors.New("encrypt forward failed")

// forwardCategory returns the category used for delivery and the encryption private key (empty = plaintext).
// It uses the same key and the same switch as HTTP encryption: when the server private key is configured the downlink data of this service
// is encrypted per pubkey, and when not configured it is plaintext (encrypt_key is left empty, by which the client tells).
func (c *SwitchboardClient) forwardCategory(opts forwardOpts) (category, serverPriv string) {
	if opts.category != "" && opts.category != c.category() {
		return opts.category, ""
	}
	return c.category(), strings.TrimSpace(c.config.Basic.MosaviServiceNsec)
}

// encryptForwardData applies per-pubkey hybrid encryption to the downlink payload, the same scheme as on the HTTP side
// (Mosavi-Go-Common/encrypt): the AES key wrapped with NIP-44 -> encrypt_key, and the body AES-encrypted and
// base64-encoded -> data (a JSON string). The client decrypts encrypt_key with its own private key + the server public key,
// and then decrypts data: exactly the same code path as decrypting an HTTP encrypted response.
func encryptForwardData(data json.RawMessage, targetPubkey, serverPriv string) (json.RawMessage, string, error) {
	wire, err := commonEncrypt.HybridEncryptAES(data, targetPubkey, serverPriv)
	if err != nil {
		return nil, "", err
	}
	ct, err := json.Marshal(wire.Body.CT)
	if err != nil {
		return nil, "", err
	}
	return ct, wire.Header.EK, nil
}
