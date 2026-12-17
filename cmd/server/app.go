package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/app"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/cron"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

func Run() {
	app.New(fx.Invoke(run)).Run()
}

// shutdownTimeout is the total budget of the shutdown phase (stop the background loops first, then drain HTTP); kept at 10s:
// it must stay below the fx default StopTimeout (15s, shared by all OnStop hooks) and the container platform stop timeout (default 30s).
const shutdownTimeout = 10 * time.Second

func run(lc fx.Lifecycle, engine *gin.Engine, cfg config.Env, sched *cron.Scheduler) {
	srv := &http.Server{
		Addr:              cfg.Basic.HttpAddress,
		Handler:           engine,
		ReadHeaderTimeout: 10 * time.Second,
	}
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			go func() {
				log.Infof("[Server] callsvc listening addr=%s", srv.Addr)
				if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Fatalf("[Server] listen addr=%s: %s", srv.Addr, log.SafeErr(err))
				}
			}()
			return nil
		},
		OnStop: func(context.Context) error {
			log.Info("[Server] gracefully shutting down")
			ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			// Flush buffered log lines last.
			defer func() { _ = log.Shutdown(ctx) }()
			// Stop the deadline scan / reconciliation / worker first, then drain requests (see cron.Scheduler for the reason).
			// Even if the background loops do not stop within the budget, HTTP is still drained: requests matter more than one more background round.
			_ = sched.Stop(ctx)
			if err := srv.Shutdown(ctx); err != nil {
				log.Errorf("[Server] shutdown failed: %v", err)
				return err
			}
			log.Info("[Server] stopped")
			return nil
		},
	})
}
