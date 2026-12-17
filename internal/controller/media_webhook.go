package controller

import (
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/logmask"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
)

// MediaWebhook is the inbound webhook of the media provider.
// An exception to the unified envelope because of the external delivery protocol: only HTTP 200 / 503 express "redelivery needed or not",
// it bypasses the authentication middleware and is protected by the provider signature. Verification and translation details live in the provider's Translator.
type MediaWebhook struct {
	fx.In

	CallService *service.Service
	Route       *gin.RouterGroup `name:"webhook-v1"`
	// No route is registered when Translator is nil.
	Translator mediaprovider.WebhookTranslator
}

// RegisterMediaWebhook registers /hooks/<provider> (stream); the public entry is the gateway prefix (if any) plus this path,
// e.g. https://<host>/hooks/stream.
// How to register the webhook on the provider side is described in the header of the provider's webhook.go file.
func RegisterMediaWebhook(c MediaWebhook) {
	if c.Translator == nil {
		return
	}
	c.Route.POST("/hooks/"+c.Translator.Provider(), c.Handle)
}

// Handle godoc
// @Summary [S-01] Stream webhook ingress
// @Description The only entry point for media facts; 200 = handled or permanently unprocessable, 503 = temporary failure, please redeliver
// @Tags Webhook
// @Accept json
// @Produce plain
// @Success 200 {string} string ""
// @Failure 503 {string} string "retry"
// @Router /hooks/{provider} [post]
func (c *MediaWebhook) Handle(ctx *gin.Context) {
	apiCtx := apicontext.NewApiContext(ctx)
	logger := log.WithTraceIds(apiCtx.GetTraceId(), apiCtx.GetRootTraceId())
	name := c.Translator.Provider()

	body, err := io.ReadAll(io.LimitReader(ctx.Request.Body, 1<<20))
	if err != nil {
		logger.Debugf("[Webhook][%s] body read failed bytes=%d: %s", name, len(body), log.SafeErr(err))
		ctx.String(http.StatusOK, "") // permanently unprocessable, no redelivery requested
		return
	}
	received := time.Now()
	fact, relevant, err := c.Translator.Translate(apiCtx, ctx.Request.Header, body)
	logFactReceived(logger, name, fact, relevant, err, len(body), received)
	if err != nil {
		if errors.Is(err, mediaprovider.ErrWebhookRejected) {
			// Signature verification failed / malformed payload: do not request redelivery (redelivery would not help).
			// One delivery is a client error; a burst means a secret mismatch or probing, so the line is aggregated:
			// at most one WARN per minute with the number held back, the others at DEBUG.
			webhookRejectLog.Warnf(logger, "[Webhook][%s] rejected: %s", name, log.SafeErr(err))
			ctx.String(http.StatusOK, "")
			return
		}
		// Temporary failure (e.g. fetching the verification key failed): ask the provider to redeliver.
		logger.Warnf("[Webhook][%s] transient failure, ask retry: %s", name, log.SafeErr(err))
		ctx.String(http.StatusServiceUnavailable, "retry")
		return
	}
	if !relevant {
		ctx.String(http.StatusOK, "")
		return
	}
	if retryable := c.CallService.ApplyFact(apiCtx, fact); retryable {
		ctx.String(http.StatusServiceUnavailable, "retry")
		return
	}
	ctx.String(http.StatusOK, "")
}

// webhookRejectLog aggregates the lines of rejected webhook deliveries (see Handle).
var webhookRejectLog = log.NewLimiter(time.Minute)

// logFactReceived logs one DEBUG line per webhook delivery with the receipt and the translation result (the outcome
// line of ApplyFact, at INFO, carries the same identifiers and the lag).
//
// lagMs = receipt time - media fact time (the timestamp in the provider payload): it measures the delay between "someone joined the room" and
// "the server knows", and is the main indicator of webhook timeliness. The raw payload is not logged (it contains provider-internal fields and may be large).
// Irrelevant events (unsubscribed type / another call type) log only the byte count, at Debug level.
func logFactReceived(logger *log.ContextLogger, provider string, fact *mediaprovider.Fact, relevant bool, err error, size int, received time.Time) {
	switch {
	case err != nil:
		// Rejections / temporary failures are logged by the caller at the proper level, not repeated here.
	case !relevant || fact == nil:
		logger.Debugf("[Webhook][%s] received irrelevant bytes=%d", provider, size)
	default:
		var occurredMS, lagMS int64
		if !fact.OccurredAt.IsZero() {
			occurredMS = fact.OccurredAt.UnixMilli()
			lagMS = received.UnixMilli() - occurredMS
		}
		// The provider reason text is third-party content and is not logged; only its presence is.
		var reason string
		if fact.Reason != "" {
			reason = " hasReason=true"
		}
		logger.WithFields(log.String("callId", fact.Room.Name)).
			Debugf("[Webhook][%s] received kind=%s user=%s session=%.16s occurredAt=%d lagMs=%d eventId=%.64s%s",
				provider, fact.Kind, logmask.Pubkey(fact.UserID), fact.Session, occurredMS, lagMS, fact.ProviderEventID, reason)
	}
}
