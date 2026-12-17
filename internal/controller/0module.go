package controller

import "go.uber.org/fx"

// Module wires the controllers: each controller registers its own routes (RegisterXxx),
// so route ownership follows the controller and no central table has to be maintained in the router.
func Module() fx.Option {
	return fx.Module("controller",
		fx.Invoke(
			RegisterCall,
			RegisterCallGroup,
			RegisterCallSync,
			RegisterMediaWebhook,
			RegisterHealth,
			RegisterDebug,
		),
	)
}
