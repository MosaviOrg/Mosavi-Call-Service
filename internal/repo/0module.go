package repo

import "go.uber.org/fx"

func Module() fx.Option {
	return fx.Module("repo", fx.Provide(
		NewCall,
		NewCallActiveSlot,
		NewCallStateTransition,
		NewCallSession,
		NewCallInvite,
		NewCallWebhookEvent,
		NewCallRoomDeleteTask,
		NewCallNostrPublishTask,
	))
}
