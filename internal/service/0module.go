package service

import (
	"time"

	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

func Module() fx.Option {
	return fx.Module("service",
		fx.Provide(
			NewFromDeps,
			// Downlink push: ws-gateway shard streams (-> WS fan-out), push events EV-001..EV-006 (see docs/push-events.md).
			NewSwitchboardClient,
			NewPushServer,
			// Cancel recipient filter: records who received the incoming-call VoIP push of this call (Switchboard Redis).
			NewVoipRungStore,
			// "Not alerted" reports of callee devices and the caller -> callee hint rate limit (same Redis).
			NewRingAlertStore,
			NewDeviceDirectory,
			NewSwitchboardHelperService,
			NewEventSink,
			// Conversation service (MOSS API) and call records (Nostr relay).
			NewConversationService,
			NewConversation,
			NewNostrServer,
			NewNostrPublisher,
			// Uplink presence (disabled by default, [presence] Enabled): a device in a call going offline -> end the 1v1 call quickly.
			NewPresenceConsumer,
		),
		fx.Invoke(RegisterSwitchboardHelper, RegisterNostrSources, RegisterPresenceConsumer),
	)
}

// NewFromDeps is the fx constructor entry (default runtime parameters are in model/call.DefaultTimers).
func NewFromDeps(
	callRepo *repo.Call,
	slotRepo *repo.CallActiveSlot,
	transitionRepo *repo.CallStateTransition,
	sessionRepo *repo.CallSession,
	inviteRepo *repo.CallInvite,
	webhookRepo *repo.CallWebhookEvent,
	roomDeleteRepo *repo.CallRoomDeleteTask,
	nostrTaskRepo *repo.CallNostrPublishTask,
	provider mediaprovider.Adapter,
	events EventSink,
	conv Conversation,
	nostr NostrPublisher,
	devices DeviceDirectory,
	rung VoipRungStore,
	ringAlerts RingAlertStore,
	cfg config.Env,
) *Service {
	// Skipping the cancel for already-awake iOS devices only makes sense when "always VoIP for iOS incoming calls" is on (when it is off, online devices do not receive the cancel anyway).
	var awake VoipRungStore
	if cfg.Moss.PushIOSAlwaysVoip && cfg.Moss.PushIOSCancelSkipAwake {
		awake = rung
	}
	return New(Options{
		Repos: Repos{
			Call: callRepo, Slot: slotRepo, Transition: transitionRepo,
			Session: sessionRepo, Invite: inviteRepo,
			Webhook: webhookRepo, RoomDelete: roomDeleteRepo, NostrTask: nostrTaskRepo,
		},
		Provider: provider, Events: events, Conversation: conv, Nostr: nostr, Devices: devices,
		// PresenceGrace is configurable (the eventual-consistency delay of the snapshot depends on the provider), 0 takes the default.
		Timers: call.Timers{
			PresenceGrace:  time.Duration(cfg.Media.PresenceGraceSec) * time.Second,
			SnapshotGiveUp: time.Duration(cfg.Media.SnapshotGiveUpSec) * time.Second,
			LeaveConfirm:   cfg.Media.LeaveConfirm(), // 1.5s when not configured
		},
		PreciseLeaveConfirm: !cfg.Media.LeaveConfirmScanOnly,
		LeaveConfirmTrustDB: cfg.Media.LeaveConfirmTrustDB,
		HintVerifyDelay:     cfg.Media.HintVerifyDelay(),
		GroupMax:            cfg.Call.GroupMax,
		AwakeMarks:          awake,
		RingAlerts:          ringAlerts,
		// 0 = default 24h (defaultNotAlertedHintWindow).
		NotAlertedHintWindow: time.Duration(cfg.Call.NotAlertedHintWindowSec) * time.Second,
	})
}
