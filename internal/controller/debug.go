package controller

import (
	"context"
	"errors"
	"strings"

	commonapi "github.com/MosaviOrg/Mosavi-Go-Common/apicontext"
	"github.com/MosaviOrg/Mosavi-Go-Common/appnotice"
	"github.com/MosaviOrg/Mosavi-Go-Common/appnotice/debugapi"
	"github.com/gin-gonic/gin"
	"go.uber.org/fx"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/service"
)

// Debug holds debug endpoints for client integration testing; they are registered only when basic.Env = debug, and release has no such routes.
type Debug struct {
	fx.In

	Switchboard *service.SwitchboardClient
	Route       *gin.RouterGroup `name:"api-v1"`
	Config      config.Env
}

func RegisterDebug(c Debug) {
	if !c.Config.Basic.IsDebug() {
		return
	}
	// App notice and conversation notification: the response envelope and notice are echoed as requested, and with chatMessage a conversation notification is sent over the long-lived connection.
	c.Route.POST("/debug/notice", debugNoticeHandler(c.Switchboard))
	log.Warnf("[Config] basic.env = %q: the debug endpoint POST /api/v1/debug/notice is registered (development only; use \"release\" for a deployment)", c.Config.Basic.Env)
}

// debugNoticeHandler is the debug/notice handler. The conversation notification goes only to the caller's own devices
// (selfOnlySender): the app shows it as a server-authored system message.
func debugNoticeHandler(sender appnotice.Sender) gin.HandlerFunc {
	return debugapi.Handler(selfOnlySender{next: sender}, debugapi.Options{BadRequestCode: int(xerror.CodeInvalidParam)})
}

// errDebugTargetNotCaller is returned when the debug endpoint is asked to notify anyone but the caller.
var errDebugTargetNotCaller = errors.New("debug notice: the target must be the caller")

// selfOnlySender delivers debug conversation notifications only to the caller (the Pubkey of the request, carried by the
// go-common ApiContext that debugapi passes as ctx). Anything else is refused without sending, so the debug endpoint can
// never put a "system" message into another user's conversation, whatever the debugapi version does with targetPubkey.
type selfOnlySender struct {
	next appnotice.Sender
}

func (s selfOnlySender) SendChatMessage(ctx context.Context, to appnotice.Target, m appnotice.ChatMessage) (appnotice.Delivery, error) {
	actx, ok := ctx.(*commonapi.ApiContext)
	if !ok || actx.Pubkey == "" || !strings.EqualFold(actx.Pubkey, to.Pubkey) {
		return appnotice.Delivery{}, errDebugTargetNotCaller
	}
	return s.next.SendChatMessage(ctx, to, m)
}
