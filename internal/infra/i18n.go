package infra

import (
	"context"
	"fmt"
	"time"

	gci18n "github.com/MosaviOrg/Mosavi-Go-Common/i18n"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// i18n multi-language text client (go-common/i18n): pulls the full text snapshot from cms, used to render downlink text events
// (push-events document, EV-007) in the language of the **recipient**.
//
// It is still constructed when BaseUrl is not configured (the client then holds an empty snapshot), so every render misses and the event carries only
// toastKey, which the client handles with its local text table, as before the integration. Callers therefore need no nil check.

// NewI18nClient builds the client from cfg.I18n; construction makes no network request, the first refresh happens in OnStart.
func NewI18nClient(cfg config.Env) *gci18n.Client {
	opts := []gci18n.Option{
		gci18n.WithSource(cfg.I18n.BaseUrl),
		gci18n.WithLogger(i18nLogAdapter{}),
	}
	if cfg.I18n.CacheFile != "" {
		opts = append(opts, gci18n.WithCacheFile(cfg.I18n.CacheFile))
	}
	if cfg.I18n.RefreshInterval != "" {
		d, err := time.ParseDuration(cfg.I18n.RefreshInterval)
		if err != nil {
			log.Warnf("[i18n] invalid RefreshInterval %q, using default: %v", cfg.I18n.RefreshInterval, err)
		} else {
			opts = append(opts, gci18n.WithRefreshInterval(d))
		}
	}
	return gci18n.New(opts...)
}

// RegisterI18nRuntime hooks the snapshot fetching into the fx lifecycle.
//
// A failed first refresh **only warns and does not fail fast**: a preloaded local cache is the fallback, and a render miss falls back to
// "send toastKey only"; failing to fetch the texts must not bring the call service down.
func RegisterI18nRuntime(lc fx.Lifecycle, client *gci18n.Client, cfg config.Env) {
	if cfg.I18n.BaseUrl == "" {
		log.Infof("[i18n] BaseUrl not configured, downlink text events carry the key only (rendered locally by the client)")
		return
	}
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			if err := client.Start(ctx); err != nil {
				log.Warnf("[i18n] first refresh failed (fallback to cache/key-only): %s", log.SafeErr(err))
				return nil
			}
			log.Infof("[i18n] client started source=%s version=%s langs=%v",
				log.Scrub(cfg.I18n.BaseUrl), client.Version(), client.EnabledLanguages())
			return nil
		},
		OnStop: func(ctx context.Context) error {
			if err := client.Close(ctx); err != nil {
				log.Warnf("[i18n] close returned err: %s", log.SafeErr(err))
			}
			return nil
		},
	})
}

// i18nLogAdapter adapts the go-common i18n.Logger to this service's logging.
type i18nLogAdapter struct{}

// The go-common i18n lines can quote the bundle URL or a transport error: scrubbed before they are written.
func (i18nLogAdapter) Debugf(t string, a ...any) { log.Debugf("%s", log.Scrub(fmt.Sprintf(t, a...))) }
func (i18nLogAdapter) Warnf(t string, a ...any)  { log.Warnf("%s", log.Scrub(fmt.Sprintf(t, a...))) }
func (i18nLogAdapter) Errorf(t string, a ...any) { log.Errorf("%s", log.Scrub(fmt.Sprintf(t, a...))) }
