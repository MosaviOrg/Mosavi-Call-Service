package server

import (
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/cron"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
)

// probeRunner: when the scan loop receives the stop signal it issues one HTTP request; if the server has already been shut down by then, the request fails.
type probeRunner struct {
	url              string
	servedDuringStop atomic.Bool
}

func (p *probeRunner) RunScanner(ctx *apicontext.ApiContext) {
	<-ctx.Done()
	resp, err := (&http.Client{Timeout: time.Second}).Get(p.url)
	if err == nil {
		_ = resp.Body.Close()
		p.servedDuringStop.Store(resp.StatusCode == http.StatusOK)
	}
}
func (p *probeRunner) RunReconciler(ctx *apicontext.ApiContext) { <-ctx.Done() }
func (p *probeRunner) RunWorkers(ctx *apicontext.ApiContext)    { <-ctx.Done() }

// SIGTERM shutdown order: stop the background loops (scan / reconciliation / worker) first, then drain HTTP.
// HTTP is still serving when the background loops exit, which proves Shutdown happens after they have stopped.
func TestShutdownStopsBackgroundLoopsBeforeDrainingHTTP(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/ping", func(c *gin.Context) { c.String(http.StatusOK, "pong") })
	cfg := config.Env{}
	cfg.Basic.HttpAddress = addr
	probe := &probeRunner{url: "http://" + addr + "/ping"}
	sched := cron.NewScheduler(probe)

	app := fxtest.New(t, fx.Supply(engine, cfg, sched), fx.Invoke(run))
	app.RequireStart()
	sched.Start() // started by the OnStart hook of the cron module in production
	up := false
	for i := 0; i < 100 && !up; i++ {
		if resp, err := http.Get(probe.url); err == nil {
			_ = resp.Body.Close()
			up = true
		} else {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !up {
		t.Fatal("server did not come up")
	}
	app.RequireStop()
	if !probe.servedDuringStop.Load() {
		t.Fatal("HTTP was already closed when the background loops stopped: the shutdown order must be background loops first, then HTTP drain")
	}
}
