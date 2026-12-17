package service

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/request"
)

// Device directory (the adapter of the DeviceDirectory port):
// online devices come from the Switchboard connection keys and offline devices from the /queryDevices of the push service
// (push_tokens).
//
// The deviceID on both sides is the same uuid reported by the client: the Switchboard connection field is
// `<uuid>_<connection time>` and push_tokens.device_id is the raw value of the `device-id` header; they are merged by uuid,
// case-insensitively.

const (
	pushQueryDevicesDefaultPath = "/queryDevices"
	pushQueryDevicesBatch       = 200 // per-batch limit of the push service
)

// pushDevice is one device in the /queryDevices response.
type pushDevice struct {
	DeviceID   string   `json:"deviceId"`
	OS         string   `json:"os"`
	Device     string   `json:"device"`
	TokenTypes []string `json:"tokenTypes"`
	UpdatedAt  int64    `json:"updatedAt"`
}

// queryDevicesEnabled: enabled only when the service-to-service base URL is configured; when it is not, the directory has only the Switchboard source.
func (p *PushServer) queryDevicesEnabled() bool {
	return strings.TrimSpace(p.config.Moss.PushServiceBaseUrl) != ""
}

// QueryDevices calls /queryDevices of the push service in batches of 200. If any batch fails an error is returned as a whole:
// a partial result would make the caller misjudge "not found" as "no device".
func (p *PushServer) QueryDevices(ctx *apicontext.ApiContext, pubkeys []string) (map[string][]pushDevice, error) {
	if !p.queryDevicesEnabled() {
		return nil, fmt.Errorf("push-service base url not configured")
	}
	out := make(map[string][]pushDevice, len(pubkeys))
	for start := 0; start < len(pubkeys); start += pushQueryDevicesBatch {
		end := start + pushQueryDevicesBatch
		if end > len(pubkeys) {
			end = len(pubkeys)
		}
		part, err := p.queryDevicesBatch(ctx, pubkeys[start:end])
		if err != nil {
			return nil, err
		}
		for pk, devs := range part {
			out[pk] = devs
		}
	}
	return out, nil
}

func (p *PushServer) queryDevicesBatch(ctx *apicontext.ApiContext, pubkeys []string) (map[string][]pushDevice, error) {
	path := strings.TrimSpace(p.config.Moss.PushQueryDevicesPath)
	if path == "" {
		path = pushQueryDevicesDefaultPath
	}
	body := map[string]any{"pubkeys": pubkeys}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	// The service-to-service entry does not verify signatures; the service identity headers are still sent following the Moss convention, so the peer can trace the origin.
	headers, err := request.MossApiReqHeaderParse(p.config, http.MethodPost, path, "", body)
	if err != nil {
		return nil, fmt.Errorf("sign: %w", err)
	}
	url := strings.TrimRight(p.config.Moss.PushServiceBaseUrl, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("queryDevices status=%d bodyBytes=%d", resp.StatusCode, len(raw))
	}
	var env mossEnvelope[map[string][]pushDevice]
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("queryDevices decode: %w", err)
	}
	if env.Code != mossCodeOK {
		return nil, fmt.Errorf("queryDevices rejected code=%d msg=%s", env.Code, env.Msg)
	}
	return env.Data, nil
}

func unixNow() int64 { return time.Now().Unix() }

// deviceUASource / pushDeviceSource are the two sources of the directory, extracted as interfaces only for testability.
type deviceUASource interface {
	DeviceUserAgents(pubkey string) map[string]string
}

type pushDeviceSource interface {
	queryDevicesEnabled() bool
	QueryDevices(ctx *apicontext.ApiContext, pubkeys []string) (map[string][]pushDevice, error)
}

type deviceDirectory struct {
	online deviceUASource
	push   pushDeviceSource
	now    func() int64
}

// NewDeviceDirectory assembles the device directory (fx).
func NewDeviceDirectory(sb *SwitchboardClient, push *PushServer) DeviceDirectory {
	return &deviceDirectory{online: sb, push: push, now: unixNow}
}

func (d *deviceDirectory) Devices(ctx *apicontext.ApiContext, pubkeys []string) (map[string][]Device, error) {
	out := make(map[string][]Device, len(pubkeys))
	// An absent or failing offline source is reported as an error and does not degrade to "online only": the caller uses it to judge whether
	// every device of the peer reported something, and without the offline half every device that is not online right now would be missed.
	if d.push == nil || !d.push.queryDevicesEnabled() {
		return nil, errNoOfflineSource
	}
	offline, err := d.push.QueryDevices(ctx, pubkeys)
	if err != nil {
		return nil, err
	}
	now := d.now()
	for _, pk := range pubkeys {
		byID := map[string]*Device{}
		order := []string{}
		if d.online != nil {
			for field, ua := range d.online.DeviceUserAgents(pk) {
				id := deviceUUID(field)
				byID[id] = &Device{DeviceID: id, OS: osOfUA(ua), Online: true, UpdatedAt: now}
				order = append(order, id)
			}
		}
		for _, pd := range offline[pk] {
			id := strings.ToLower(strings.TrimSpace(pd.DeviceID))
			if cur, ok := byID[id]; ok {
				// The online connection prevails; only the fields missing in the online UA are filled in.
				if cur.OS == "" {
					cur.OS = pd.OS
				}
				continue
			}
			byID[id] = &Device{DeviceID: id, OS: pd.OS, UpdatedAt: pd.UpdatedAt}
			order = append(order, id)
		}
		sort.Strings(order)
		devs := make([]Device, 0, len(order))
		for _, id := range order {
			devs = append(devs, *byID[id])
		}
		out[pk] = devs
	}
	return out, nil
}

// deviceUUID restores the client uuid (lower case) from the Switchboard route field `<uuid>_<connection time>`.
func deviceUUID(field string) string {
	if i := strings.Index(field, "_"); i > 0 {
		field = field[:i]
	}
	return strings.ToLower(strings.TrimSpace(field))
}

var uaOSPattern = regexp.MustCompile(`\bOS/(\S+)`)

// osOfUA takes OS/ios or OS/android from the raw UA (the UserAgentInfo of go-common has an OS field, but its field name
// changed between two versions, so going back to the raw text is the most robust).
func osOfUA(ua string) string {
	if m := uaOSPattern.FindStringSubmatch(ua); len(m) > 1 {
		return strings.ToLower(m[1])
	}
	return ""
}

var errNoOfflineSource = errors.New("devices: push-service base url not configured")

// partition splits the list into a kept part and a removed part according to drop, keeping the original order.
func partition(users []string, drop func(string) bool) (kept, dropped []string) {
	for _, u := range users {
		if drop(u) {
			dropped = append(dropped, u)
			continue
		}
		kept = append(kept, u)
	}
	return kept, dropped
}
