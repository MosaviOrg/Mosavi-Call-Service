// Package app assembles the fx application.
package app

import (
	"go.uber.org/fx"
	"go.uber.org/fx/fxevent"
	"go.uber.org/zap/zapcore"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/controller"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/cron"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/infra"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider/fxwire"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
)

func New(additionalOpts ...fx.Option) *fx.App {
	envConfig, err := config.LoadEnv()
	if err != nil {
		// One FATAL line (the texts name the failed step, never a secret value; Scrub is a safeguard).
		log.Fatalf("[Config] cannot start: %s", log.Scrub(err.Error()))
	}
	if err := log.InitLogger(envConfig.Basic.LogLevel); err != nil {
		log.Warnf("[Config] basic.logLevel: %v", err)
	}
	log.Infof("[Config] loaded env=%s logLevel=%q httpAddress=%s pathPrefix=%q",
		envConfig.Basic.Env, envConfig.Basic.LogLevel, envConfig.Basic.HttpAddress, envConfig.Basic.PathPrefix)
	baseOpts := []fx.Option{
		// fx start-up events (provide / invoke / hooks) at DEBUG in the service log format; fx errors at ERROR.
		fx.WithLogger(func() fxevent.Logger {
			l := &fxevent.ZapLogger{Logger: log.Zap()}
			l.UseLogLevel(zapcore.DebugLevel)
			return l
		}),
		fx.Supply(envConfig),
		infra.Module(),
		fxwire.Module(),
		repo.Module(),
		service.Module(),
		controller.Module(),
		server.Module(),
		cron.Module(),
	}
	return fx.New(append(baseOpts, additionalOpts...)...)
}
