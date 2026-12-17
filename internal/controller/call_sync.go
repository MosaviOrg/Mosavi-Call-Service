package controller

import (
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"
	"go.uber.org/zap/zapcore"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/req"
	_ "github.com/MosaviOrg/Mosavi-Call-Service/internal/model/res"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/server/http/middlewares"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/request"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/response"
)

// CallSync holds the endpoints that align client and server state (join hint / ring status / active snapshot).
// None of them changes the call state, so no idempotency key is needed.
type CallSync struct {
	fx.In

	CallService *service.Service
	Route       *gin.RouterGroup `name:"api-v1"`
	Config      config.Env
}

func RegisterCallSync(c CallSync) {
	u := c.Route.Group("calls")

	u.POST("/:callId/joined-hint", c.JoinedHint)
	u.POST("/:callId/ring-status", c.RingStatus)
	u.GET("/active", c.ActiveCalls)
}

// RingStatus godoc
// @Summary [API-008] Report the ring status
// @Description The callee device reports whether the incoming call alerted the user (for example iOS do-not-disturb / Focus filtered the system incoming call); recorded only, no state change; alerted=false is recorded only with callerFriend=true; the response data is always {}
// @Tags CallSync
// @Accept json
// @Produce json
// @Param callId path string true "Call ID"
// @Param data body req.PostRingStatusParams true "Ring status"
// @Success 0 {object} res.Result[any] "success"
// @Failure 8610 {object} res.Result[res.CallErrorData] "not the callee of a 1v1 call / not ringing"
// @Router /api/v1/calls/{callId}/ring-status [post]
func (c *CallSync) RingStatus(ctx *gin.Context) {
	apiCtx := apicontext.NewApiContext(ctx)
	logger := log.WithTraceIds(apiCtx.GetTraceId(), apiCtx.GetRootTraceId())

	path, e := request.PathParser[req.CallIDPathParams](ctx)
	if e != nil {
		response.Error(ctx, e)
		return
	}
	body, ok := readBody(ctx)
	if !ok {
		return
	}
	params, e := request.BodyParser[req.PostRingStatusParams](ctx, body)
	if e != nil {
		response.Error(ctx, e)
		return
	}
	result, bizErr := c.CallService.ReportRingStatus(apiCtx, middlewares.Actor(ctx), path.CallID, *params.Alerted, params.CallerFriend, params.Reason)
	if bizErr != nil {
		logRejected(logger, bizErr, "[CallSync][RingStatus] callId=%s", path.CallID)
		response.Error(ctx, bizErr)
		return
	}
	response.SuccessRaw(ctx, result.Raw)
}

// JoinedHint godoc
// @Summary [API-006] Join hint
// @Description Triggered after the client SDK joined callback to verify early; a hint is not a fact and does not change state directly
// @Tags CallSync
// @Produce json
// @Param callId path string true "Call ID"
// @Success 0 {object} res.Result[any] "success"
// @Router /api/v1/calls/{callId}/joined-hint [post]
func (c *CallSync) JoinedHint(ctx *gin.Context) {
	apiCtx := apicontext.NewApiContext(ctx)
	logger := log.WithTraceIds(apiCtx.GetTraceId(), apiCtx.GetRootTraceId())

	path, e := request.PathParser[req.CallIDPathParams](ctx)
	if e != nil {
		response.Error(ctx, e)
		return
	}
	result, bizErr := c.CallService.JoinedHint(apiCtx, middlewares.Actor(ctx), path.CallID)
	if bizErr != nil {
		// A hint for a call that has moved on is normal (the hint is advisory): only server faults are logged above DEBUG.
		if rejectLevel(bizErr.Code) == zapcore.ErrorLevel {
			logRejected(logger, bizErr, "[CallSync][JoinedHint] callId=%s", path.CallID)
		} else {
			logger.Debugf("[CallSync][JoinedHint] rejected callId=%s code=%d", path.CallID, bizErr.Code)
		}
		response.Error(ctx, bizErr)
		return
	}
	response.SuccessRaw(ctx, result.Raw)
}

// ActiveCalls godoc
// @Summary [API-007] Active call snapshot
// @Description Aligns server state when the app returns to the foreground; contains no credentials and no list of members in the room
// @Tags CallSync
// @Produce json
// @Success 0 {object} res.Result[any] "success"
// @Router /api/v1/calls/active [get]
func (c *CallSync) ActiveCalls(ctx *gin.Context) {
	apiCtx := apicontext.NewApiContext(ctx)
	logger := log.WithTraceIds(apiCtx.GetTraceId(), apiCtx.GetRootTraceId())

	result, bizErr := c.CallService.ActiveCalls(apiCtx, middlewares.Actor(ctx))
	if bizErr != nil {
		logRejected(logger, bizErr, "[CallSync][ActiveCalls]")
		response.Error(ctx, bizErr)
		return
	}
	response.SuccessRaw(ctx, result.Raw)
}
