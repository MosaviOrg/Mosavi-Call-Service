package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/MosaviOrg/Mosavi-Go-Common/svcstream"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
)

// The Switchboard presence message (SwitchboardPresenceEvent in the Switchboard rum model);
// other consumers use the same shape
// (switchboardPresenceEvent).
const (
	switchboardMsgTypePresence = "presence"
	switchboardPresenceOffline = "offline"
)

type switchboardPresenceEvent struct {
	Type        string `json:"type"`
	Event       string `json:"event"`
	Pubkey      string `json:"pubkey"`
	DeviceID    string `json:"device_id,omitempty"`
	Environment string `json:"environment,omitempty"`
	Timestamp   int64  `json:"timestamp"` // seconds
}

// DeviceRouteSource looks up all current connections of a pubkey on Switchboard (implemented by *SwitchboardClient).
type DeviceRouteSource interface {
	DeviceRoutes(pubkey string) (map[string]string, error)
}

// offlineEnder is the two steps of *Service used by the presence quick end (replaceable in tests).
type offlineEnder interface {
	inCallDeviceOffline(ctx *apicontext.ApiContext, pubkey, deviceField string) (string, bool, error)
	EndOnDeviceOffline(ctx *apicontext.ApiContext, pubkey, deviceField string) (string, bool, error)
}

// PresenceWatcher: on receiving the offline of an in-call device -> wait for the confirmation window -> check the Switchboard connections to confirm no reconnect -> end the 1v1 call.
//
// The timers live only inside this process: when the process exits / a timer is lost nothing is done, and the call is still covered by the webhook + LeaveConfirm fallback
// (the behaviour without this feature), so it never ends up "neither quickly ended nor covered by the fallback".
type PresenceWatcher struct {
	ender   offlineEnder
	routes  DeviceRouteSource
	confirm time.Duration

	mu      sync.Mutex
	pending map[string]*time.Timer // pubkey|deviceUUID -> confirmation timer (only one for consecutive offlines of the same device)
	stopped bool
}

// invalidPresenceLog limits the lines of unparsable presence messages (see HandleMessage).
var invalidPresenceLog = log.NewLimiter(time.Minute)

func newPresenceWatcher(ender offlineEnder, routes DeviceRouteSource, confirm time.Duration) *PresenceWatcher {
	return &PresenceWatcher{ender: ender, routes: routes, confirm: confirm, pending: map[string]*time.Timer{}}
}

// HandleMessage handles one message of the presence stream. Only presence/offline is recognized and the rest is ignored (this service has no uplink command).
func (w *PresenceWatcher) HandleMessage(body []byte) {
	var ev switchboardPresenceEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		// One line per message if Switchboard changes its format: at most one WARN per minute, the others at DEBUG.
		invalidPresenceLog.Warnf(nil, "[Presence] invalid payload bytes=%d: %v", len(body), err)
		return
	}
	if ev.Type != switchboardMsgTypePresence || !strings.EqualFold(strings.TrimSpace(ev.Event), switchboardPresenceOffline) {
		return
	}
	pubkey, device := strings.TrimSpace(ev.Pubkey), strings.TrimSpace(ev.DeviceID)
	if pubkey == "" || device == "" {
		return
	}
	w.OnDeviceOffline(apicontext.New(), pubkey, device)
}

// OnDeviceOffline: the timer is set only when the pre-check hits (the device is the in-call device of an ANSWERED / CONNECTED 1v1 call).
func (w *PresenceWatcher) OnDeviceOffline(ctx *apicontext.ApiContext, pubkey, deviceField string) {
	callID, hit, err := w.ender.inCallDeviceOffline(ctx, pubkey, deviceField)
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).WithFields(log.String("callId", callID))
	if err != nil {
		logger.Warnf("[Presence] offline precheck failed pubkey=%s device=%s: %s", logmask.Pubkey(pubkey), logmask.Pubkey(deviceField), log.SafeErr(err))
		return
	}
	if !hit {
		return
	}
	key := pubkey + "|" + strings.ToLower(switchboardDeviceBase(deviceField))
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return
	}
	if _, dup := w.pending[key]; dup {
		return
	}
	logger.Infof("[Presence] in-call device offline, confirm in %dms pubkey=%s device=%s",
		w.confirm.Milliseconds(), logmask.Pubkey(pubkey), logmask.Pubkey(deviceField))
	bg := ctx.Detach()
	w.pending[key] = time.AfterFunc(w.confirm, func() {
		w.mu.Lock()
		delete(w.pending, key)
		stopped := w.stopped
		w.mu.Unlock()
		if !stopped {
			log.Protect(logger, "[Presence] offline confirm timer", func() { w.confirmAndEnd(bg, pubkey, deviceField) })
		}
	})
}

// confirmAndEnd: the confirmation window expired. Another connection of the same device in the Switchboard connections = reconnected, nothing is done;
// when the connections cannot be queried (Redis failure) nothing is done either: better to fall back to the media-side fallback than to hang up when unsure.
func (w *PresenceWatcher) confirmAndEnd(ctx *apicontext.ApiContext, pubkey, deviceField string) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId())
	routes, err := w.routes.DeviceRoutes(pubkey)
	if err != nil {
		logger.Warnf("[Presence] route lookup failed, leave to media fallback pubkey=%s device=%s: %s",
			logmask.Pubkey(pubkey), logmask.Pubkey(deviceField), log.SafeErr(err))
		return
	}
	if reconnectedIn(routes, deviceField) {
		logger.Infof("[Presence] device reconnected within confirm window, keep call pubkey=%s device=%s",
			logmask.Pubkey(pubkey), logmask.Pubkey(deviceField))
		return
	}
	callID, ended, err := w.ender.EndOnDeviceOffline(ctx, pubkey, deviceField)
	logger = logger.WithFields(log.String("callId", callID))
	switch {
	case err != nil:
		logger.Warnf("[Presence] end on device offline failed (media fallback remains): %s", log.SafeErr(err))
	case ended:
		logger.Infof("[Presence] call ended by device offline pubkey=%s device=%s", logmask.Pubkey(pubkey), logmask.Pubkey(deviceField))
	default:
		logger.Debugf("[Presence] offline confirmed but call no longer endable (already ended / changed)")
	}
}

// Stop cancels all confirmation timers that have not expired (on shutdown: handed back to the media-side fallback).
func (w *PresenceWatcher) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopped = true
	for k, t := range w.pending {
		t.Stop()
		delete(w.pending, k)
	}
}

// ---------- stream lifecycle ----------

// PresenceConsumer consumes the presence stream of this deployment (go-common svcstream, gwsvc:stream:<Category>).
// With [presence] Enabled=false Start returns directly and touches no Redis.
type PresenceConsumer struct {
	cfg      config.Presence
	redis    *infra.SwitchboardRedis
	watcher  *PresenceWatcher
	category string

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewPresenceConsumer(cfg config.Env, svc *Service, redis *infra.SwitchboardRedis,
	sb *SwitchboardClient) *PresenceConsumer {
	return &PresenceConsumer{
		cfg:      cfg.Presence,
		redis:    redis,
		watcher:  newPresenceWatcher(svc, sb, cfg.Presence.ConfirmWindow()),
		category: strings.TrimSpace(cfg.Presence.Category),
	}
}

func RegisterPresenceConsumer(lc fx.Lifecycle, pc *PresenceConsumer) {
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error { return pc.Start() },
		OnStop: func(ctx context.Context) error {
			pc.Stop(ctx)
			return nil
		},
	})
}

// Start starts consuming gwsvc:stream:<Category> through svcstream; registering the category, renewing the online mark and retrying after a failure after 30s are all inside svcstream,
// and instances compete in the same group (each presence reaches only one instance). When it is enabled but the Switchboard Redis is missing it returns an error to fail the start-up:
// the configuration says to enable it, and silently not enabling it means "thinking there is a quick end when there is none", with only one error line in the logs, invisible in production.
func (pc *PresenceConsumer) Start() error {
	if !pc.cfg.Enabled {
		log.Infof("[Presence] disabled ([presence] Enabled=false): not consuming Switchboard presence")
		return nil
	}
	if pc.redis == nil || pc.redis.Stream == nil {
		return errors.New("presence enabled but switchboard redis not available")
	}
	ctx, cancel := context.WithCancel(context.Background())
	pc.cancel = cancel
	consumer := svcstream.Consumer{
		Client: pc.redis.Stream, Service: pc.category, Categories: []string{pc.category}, Name: infra.InstanceID(),
		// A panic is caught by svcstream and the entry is left for retry.
		Handle: func(_ context.Context, payload []byte) error { pc.watcher.HandleMessage(payload); return nil },
		// svcstream's own levels: dropped entries ERROR, Redis retries WARN (rate-limited), per-entry retries DEBUG.
		Logger: log.KV(),
	}
	pc.wg.Add(1)
	go func() {
		defer pc.wg.Done()
		log.Protect(nil, "[Presence] svcstream consumer", func() {
			if err := consumer.Run(ctx); ctx.Err() == nil {
				log.Errorf("[Presence] svcstream consumer exited: %s", log.SafeErr(err))
			}
		})
	}()
	log.Infof("[Presence] consuming Switchboard presence category=%s stream=%s instance=%s confirmMs=%d",
		pc.category, svcstream.StreamKey(pc.category), consumer.Name, pc.watcher.confirm.Milliseconds())
	return nil
}

// Stop cancels the consumer and the in-flight confirmation timers. The online mark of svcstream is renewed by the other instances
// of the same service and is not deleted (it becomes invalid when it expires).
func (pc *PresenceConsumer) Stop(ctx context.Context) {
	if pc.cancel == nil {
		return
	}
	pc.cancel()
	pc.watcher.Stop()
	done := make(chan struct{})
	go func() {
		pc.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		log.Warnf("[Presence] consumer still running at stop deadline: %v", ctx.Err())
	}
}
