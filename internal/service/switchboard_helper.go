package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"time"

	commonapi "github.com/MosaviOrg/Mosavi-Go-Common/apicontext"
	gci18n "github.com/MosaviOrg/Mosavi-Go-Common/i18n"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
)

const (
	// switchboardNotifyQueueCap is the capacity of the pending-send queue of each shard; when full, events are dropped with a warning:
	// "notifications are not queued and not retried", and a missed delivery is covered by the client's foreground /active-calls compensation and the local stop-ringing timer.
	switchboardNotifyQueueCap = 1024
	// switchboardNotifyShards is the number of send shards, one worker per shard (to limit concurrency and keep goroutines from exploding under bursts of traffic).
	// Events of the same call land on the same shard by callId and are sent in order: the client deduplicates through the version fence,
	// and with concurrent sending a larger version may arrive first and the smaller version after it would be dropped.
	// ponytail: a shard is serial, so one slow delivery (up to a 30s timeout / synchronous offline wake-up) holds up the other calls on the same shard; add shards if that is not enough.
	switchboardNotifyShards = 16
	// switchboardNotifyTimeout is the timeout of one delivery.
	switchboardNotifyTimeout = 30 * time.Second
	// switchboardMaxMessageSize is the maximum size of one Switchboard message.
	switchboardMaxMessageSize = 1024 * 1024
)

// SwitchboardHelperService is the Switchboard implementation of EventSink: it delivers the call events produced by the state machine
// (EV-001..EV-006 of the push-events document) to the online devices of the target pubkey.
//
// Boundary with the state machine: Deliver only puts the Delivery into an in-memory queue and returns, and the real
// shard stream writes are done in a worker with an **independent background context**: events are sent only after the HTTP transaction commits
// (see pending/flush in events.go), when the request ctx may be cancelled at any time, and borrowing it would make a delivery die
// halfway; it also avoids adding the Redis round-trip latency to the duration of the client API.
type SwitchboardHelperService struct {
	switchboardClient *SwitchboardClient
	pushServer        *PushServer
	i18n              *gci18n.Client
	config            config.Env

	tasks    []chan Delivery // sharded by callId, see switchboardNotifyShards
	wg       sync.WaitGroup
	stopOnce sync.Once
	stop     chan struct{}
}

func NewSwitchboardHelperService(
	config config.Env,
	switchboardClient *SwitchboardClient,
	pushServer *PushServer,
	i18nClient *gci18n.Client,
) *SwitchboardHelperService {
	tasks := make([]chan Delivery, switchboardNotifyShards)
	for i := range tasks {
		tasks[i] = make(chan Delivery, switchboardNotifyQueueCap)
	}
	return &SwitchboardHelperService{
		switchboardClient: switchboardClient,
		pushServer:        pushServer,
		i18n:              i18nClient,
		config:            config,
		tasks:             tasks,
		stop:              make(chan struct{}),
	}
}

// RegisterSwitchboardHelper hooks the start and stop of the worker pool (fx lifecycle).
func RegisterSwitchboardHelper(lc fx.Lifecycle, helper *SwitchboardHelperService) {
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			helper.Start()
			return nil
		},
		OnStop: func(context.Context) error {
			helper.Close()
			return nil
		},
	})
}

func (s *SwitchboardHelperService) Start() {
	if !s.switchboardClient.Enabled() {
		// A local environment without the Switchboard Redis configured: events are only logged and the state machine is not blocked.
		log.Warnf("[Switchboard] helper: switchboard redis not configured, call events will only be logged")
	}
	for i := range s.tasks {
		s.wg.Add(1)
		go s.runWorker(i)
	}
	log.Infof("[Switchboard] helper started shards=%d category=%s",
		len(s.tasks), s.switchboardClient.category())
}

func (s *SwitchboardHelperService) Close() {
	s.stopOnce.Do(func() { close(s.stop) })
	s.wg.Wait()
}

// Deliver implements EventSink: it enqueues non-blockingly to the shard it belongs to by callId. When the queue is full it drops with a warning (see switchboardNotifyQueueCap).
func (s *SwitchboardHelperService) Deliver(ctx *apicontext.ApiContext, d Delivery) {
	d.Ctx = ctx
	d.EnqueuedAt = time.Now()
	if len(d.Targets) == 0 {
		return
	}
	select {
	case s.tasks[shardOf(d.Event.CallID, len(s.tasks))] <- d:
	default:
		// Call signalling is lost (the peer can keep ringing): ERROR, at most one line per minute with the number of
		// drops since the previous one (the others at DEBUG).
		queueFullLog.Errorf(log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId()).
			WithFields(log.String("callId", d.Event.CallID)),
			"[Switchboard] notify queue full, dropping event cmd=%s targets=%d",
			d.Event.Cmd, len(d.Targets))
	}
}

var (
	// queueFullLog limits the ERROR lines of dropped events (see Deliver).
	queueFullLog = log.NewLimiter(time.Minute)
	// untranslatedOnce writes the "text not localized" line once per field / key / bundle per hour.
	untranslatedOnce = log.NewKeyedLimiter(time.Hour)
)

// shardOf: the same callId always lands on the same shard.
func shardOf(callID string, n int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(callID))
	return int(h.Sum32() % uint32(n))
}

func (s *SwitchboardHelperService) runWorker(shard int) {
	defer s.wg.Done()
	for {
		select {
		case <-s.stop:
			s.drain(shard)
			return
		case d := <-s.tasks[shard]:
			s.sendOne(shard, d)
		}
	}
}

// drain makes a best effort at shutdown to send the events still in the queue: losing a stop-ringing event (EV-002 / EV-004 / EV-006)
// would make the peer keep ringing until the local timer covers it, which is worth the extra effort within the shutdown window.
func (s *SwitchboardHelperService) drain(shard int) {
	for {
		select {
		case d := <-s.tasks[shard]:
			s.sendOne(shard, d)
		default:
			return
		}
	}
}

// sendOne handles one delivery; a panic must not affect the other workers.
func (s *SwitchboardHelperService) sendOne(workerID int, d Delivery) {
	// The Delivery carries the ApiContext from the time of enqueueing, so delivery logs are still in the same trace as the request that triggered them.
	logger := s.deliveryLogger(d)
	defer func() {
		if r := recover(); r != nil {
			log.Recovered(logger, fmt.Sprintf("[Switchboard] worker %d cmd=%s", workerID, d.Event.Cmd), r)
		}
	}()
	if err := s.SendSwitchboardNotification(d); err != nil {
		logSendFailure(logger, d, err)
	}
}

// logSendFailure is the one line of a failed delivery (the client returns its per-pubkey failures joined): ERROR when
// an encryption failure withheld the event (a server key problem), WARN for stream write failures (the push fallback
// still runs for the recipients the stream did not reach).
func logSendFailure(logger *log.ContextLogger, d Delivery, err error) {
	failed := 1
	first := err
	if joined, ok := err.(interface{ Unwrap() []error }); ok && len(joined.Unwrap()) > 0 {
		failed = len(joined.Unwrap())
		first = joined.Unwrap()[0]
	}
	if errors.Is(err, ErrEncryptForward) {
		logger.Errorf("[Switchboard] send failed cmd=%s stateVersion=%d targets=%d failed=%d: %s",
			d.Event.Cmd, d.Event.StateVersion, len(d.Targets), failed, log.SafeErr(first))
		return
	}
	logger.Warnf("[Switchboard] send failed cmd=%s stateVersion=%d targets=%d failed=%d: %s",
		d.Event.Cmd, d.Event.StateVersion, len(d.Targets), failed, log.SafeErr(first))
}

// SendSwitchboardNotification serializes the event and delivers it to the target devices.
// When ExcludeDeviceID is non-empty it takes the "the person's other devices" path (see SendForwardExcludingDevice).
//
// Text events and call.end carrying an end notice are rendered one by one in the recipient's language.
func (s *SwitchboardHelperService) SendSwitchboardNotification(d Delivery) error {
	switch d.Event.Cmd {
	case CmdToast:
		return s.sendToast(d)
	case CmdEnd:
		if d.Event.EndReasonKey != "" {
			return s.sendEndWithReason(d)
		}
	case CmdMissed:
		// A missed-call notice goes only through Push (Push-003) and not through Switchboard: people who are online already have the call.end of the same terminal state on WS.
		s.pushServer.PushMissed(d.Ctx.Detach(), d)
		return nil
	case CmdRingCancel:
		// The cancel goes only through Push (Push-002), and the recipients = the people who received the incoming-call VoIP among those "still ringing" given by the sender,
		// excluding the devices online on WS right now; stopping the ringing on WS is the job of the call.end in the same transaction.
		s.pushServer.PushRingCancel(d.Ctx.Detach(), d)
		return nil
	}
	return s.sendOneDelivery(d)
}

// sendToast renders and delivers EV-007 per recipient.
//
// Other events fan out one payload to several pubkeys, but text events cannot: everyone has to see the sentence in their own language.
// Busy notices are very few (at most one per call attempt), so sending them one by one is not worth batch optimization.
func (s *SwitchboardHelperService) sendToast(d Delivery) error {
	var firstErr error
	for _, target := range d.Targets {
		one := d
		one.Targets = []string{target}
		one.Event.Data = s.toastDataFor(d.Event.Data, s.switchboardClient.UserAgentOf(target))
		if err := s.sendOneDelivery(one); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *SwitchboardHelperService) sendEndWithReason(d Delivery) error {
	var firstErr error
	for _, target := range d.Targets {
		one := d
		one.Targets = []string{target}
		one.Event.Data = s.localizedDataFor(d.Event.Data, s.switchboardClient.UserAgentOf(target),
			d.Event.EndReasonKey, "endReason", "Call timed out. Please try again.")
		if err := s.sendOneDelivery(one); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// toastDataFor adds the **recipient-language** text toastText to a text event payload; this field is always present (iOS parses it as required,
// and a missing field makes the whole notice be dropped; the server guarantees the data structure).
//
// ua is the User-Agent of the **recipient's** WS connection (obtained by sendToast from the Switchboard connection metadata),
// not the caller's: the text is for the recipient to read, while a different person triggered this delivery. When no UA can be obtained
// i18n uses the default language (en); when i18n is not enabled / the snapshot could not be pulled / the entry is not registered the built-in fallback
// toastFallbackTexts is used: a key is never sent out as text.
//
// ⚠️ What is added is the **already localized template with placeholders kept as they are** (no args passed). The XX in the text is a nickname,
// while the server has only the pubkey: the nickname is on the client and may also be overridden by a local remark. The client fills
// the placeholders from params and need not translate again.
func (s *SwitchboardHelperService) toastDataFor(data map[string]any, ua string) map[string]any {
	key, _ := data["toastKey"].(string)
	return s.localizedDataFor(data, ua, key, "toastText", toastFallbackTexts[key])
}

// localizedDataFor returns a copy with the localized text and does not rewrite the payload used by other recipients.
func (s *SwitchboardHelperService) localizedDataFor(data map[string]any, ua, key, field, fallback string) map[string]any {
	var text string
	if s.i18n != nil && key != "" {
		// TOr is used instead of TLang: a TLang miss returns the **key itself**, which would send a key
		// out as text; a TOr miss returns the fallback (here an empty string), which is exactly what is needed to decide whether to fall back.
		text = s.i18n.TOr(uaContext{Context: context.Background(), ua: commonapi.ParseUserAgent(ua)}, key, "")
	}
	if text == "" {
		// Falling back is by design, but a **silent** fallback leaves no way to find the cause: this line tells the causes apart:
		// i18n=false means BaseUrl is not configured; bundle="" means the snapshot was never pulled (the first refresh meeting a cms restart and getting a 503
		// is normal); if both are fine and it is still empty, the key is not registered in cms.
		// Without i18n (an allowed configuration, reported once at start-up) the line is DEBUG; with i18n it is INFO once per
		// field / key / bundle per hour, DEBUG for the repeats (one line per recipient otherwise).
		var bundle string
		if s.i18n != nil {
			bundle = s.i18n.Version()
		}
		line := log.Debugf
		if s.i18n != nil && untranslatedOnce.Allow(field+"|"+key+"|"+bundle) {
			line = log.Infof
		}
		line("[i18n] text not localized, using the built-in text: field=%s key=%s i18n=%t bundle=%q",
			field, key, s.i18n != nil, bundle)
		text = fallback
	}
	out := make(map[string]any, len(data)+1)
	for k, v := range data {
		out[k] = v
	}
	out[field] = strings.ReplaceAll(text, `\n`, "\n") // a literal \n in an entry is normalized to a real line break
	return out
}

// uaContext wraps the recipient's UA into a carrier that go-common i18n recognizes: it only requires GetUserAgent.
type uaContext struct {
	context.Context
	ua commonapi.UserAgentInfo
}

func (c uaContext) GetUserAgent() commonapi.UserAgentInfo { return c.ua }

func (s *SwitchboardHelperService) sendOneDelivery(d Delivery) error {
	jsonData, err := json.Marshal(d.Event)
	if err != nil {
		return err
	}
	logger := s.deliveryLogger(d)
	if len(jsonData) > switchboardMaxMessageSize {
		// The event is dropped (and the push fallback skipped): a server bug, the recipient never gets it.
		logger.Errorf("[Switchboard] message too large, event dropped cmd=%s size=%d max=%d",
			d.Event.Cmd, len(jsonData), switchboardMaxMessageSize)
		return nil
	}

	if !s.switchboardClient.Enabled() {
		logger.Infof("[Switchboard] call event (switchboard disabled, log only) cmd=%s stateVersion=%d targets=%d excludeDevice=%q",
			d.Event.Cmd, d.Event.StateVersion, len(d.Targets), logmask.Pubkey(d.ExcludeDeviceID))
		return nil
	}

	// Independent ApiContext: flush happens after the HTTP transaction commits and the request ctx may already be cancelled;
	// Detach keeps the trace chain while leaving the request lifecycle, and then the delivery timeout is applied on top.
	ctx := d.Ctx.Detach()
	timeoutCtx, cancel := context.WithTimeout(ctx.Context, switchboardNotifyTimeout)
	defer cancel()
	ctx.Context = timeoutCtx

	var res ForwardResult
	sendStart := time.Now()
	if d.ExcludeDeviceID != "" {
		res, err = s.switchboardClient.SendForwardExcludingDevice(ctx, d.Targets, d.ExcludeDeviceID, jsonData)
	} else {
		res, err = s.switchboardClient.SendForward(ctx, d.Targets, jsonData)
	}
	// A line is also left on success (failures are logged by sendOne as Warn): the latency from the state transition to the event really being sent
	// (queueMs queueing + sendMs stream write) is the server's part of "how long until the peer sees the incoming call / hang-up".
	if err == nil {
		var queueMs int64
		if !d.EnqueuedAt.IsZero() {
			queueMs = sendStart.Sub(d.EnqueuedAt).Milliseconds()
		}
		logger.Infof("[Switchboard] sent cmd=%s stateVersion=%d recipients=%d offline=%d queueMs=%d sendMs=%d",
			d.Event.Cmd, d.Event.StateVersion, len(d.Targets), len(res.Offline), queueMs, time.Since(sendStart).Milliseconds())
	}
	// Offline targets go to the wake-up channel: it complements rather than excludes WS, and when a race causes duplicate arrivals the client deduplicates by version.
	s.wakeOffline(ctx, d, wakeTargets(d, res.Offline))
	return err
}

// wakeTargets: the recipients handed to the wake-up channel. Incoming calls are split by device: an online person may also have offline devices (multi-device login),
// so all recipients are handed to the push layer, which excludes the devices online right now (incomingExclusion): online devices go only through WS and offline devices
// only through push. Other events wake only people who have no connection at all.
func wakeTargets(d Delivery, offline []string) []string {
	if d.Event.Cmd == CmdIncoming {
		return d.Targets
	}
	return offline
}

// deliveryLogger takes the trace carried by the Delivery: the worker is asynchronous, but the trace of an event comes from
// the request that put it into the queue, so a delivery failure can be tied into one chain with the business operation.
func (s *SwitchboardHelperService) deliveryLogger(d Delivery) *log.ContextLogger {
	var traceID, rootTraceID string
	if d.Ctx != nil {
		traceID, rootTraceID = d.Ctx.GetTraceId(), d.Ctx.GetRootTraceId()
	}
	return log.WithTraceIds(traceID, rootTraceID).
		WithFields(log.String("callId", d.Event.CallID))
}

// NewEventSink binds the Switchboard implementation to the EventSink port (for fx wiring).
func NewEventSink(helper *SwitchboardHelperService) EventSink { return helper }

// wakeOffline takes the offline wake-up channel for targets that have no online WS route (Push-001 incoming call);
// the cancel is not sent here, see CmdRingCancel.
func (s *SwitchboardHelperService) wakeOffline(ctx *apicontext.ApiContext, d Delivery, offline []string) {
	if len(offline) == 0 {
		return
	}
	s.pushServer.WakeOffline(ctx, d, offline)
}
