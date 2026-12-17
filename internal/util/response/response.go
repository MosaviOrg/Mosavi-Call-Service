// Package response unifies the business response envelope: HTTP is always 200 + {code, msg, data}
// (see docs/api.yaml; /hooks/stream is an exception because of the external delivery protocol).
package response

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	gci18n "github.com/MosaviOrg/Mosavi-Go-Common/i18n"
	"github.com/gin-gonic/gin"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/res"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
)

// i18n renders the msg of a failure envelope in the language of the requester. It is injected at start-up by UseI18n of the server module;
// when not injected (unit tests) msg falls back to the text key.
var i18n *gci18n.Client

// UseI18n injects the multi-language client (fx.Invoke).
func UseI18n(c *gci18n.Client) { i18n = c }

// msgFor takes the text key by code and renders it in the language of the request UA; the generic error text gets the error code appended.
// A missing entry (not injected / the snapshot was not pulled / not registered in cms) falls back to the key itself: with the key the client can still
// match its local text table, while an internal diagnostic string would be of no use to it.
//
// For codes with a candidate chain (xerror.preferredToastKeys: the dedicated key is not yet confirmed to be registered in cms) the dedicated key is tried first,
// and when the entry is missing it falls back to the generic error + error code; when all are missing it falls back to the key of the last candidate.
func msgFor(c *gin.Context, code xerror.Code) string {
	cands := code.ToastTexts()
	if i18n != nil {
		ctx := apicontext.NewApiContext(c)
		for _, cand := range cands {
			text := i18n.TOr(ctx, cand.Key, "")
			if text == "" {
				continue
			}
			text = strings.ReplaceAll(text, `\n`, "\n") // a literal \n in an entry is normalized to a real line break
			if cand.WithCode {
				text += strconv.Itoa(int(code))
			}
			return text
		}
	}
	return cands[len(cands)-1].Key
}

// Success returns a success envelope.
func Success[T any](c *gin.Context, data T) {
	c.JSON(http.StatusOK, res.Result[T]{
		Code: int(xerror.CodeSuccess), Msg: "ok", Data: data,
	})
}

// SuccessRaw returns a success envelope whose data takes already serialized JSON.
// A replay must go through here: the sealed bytes go out as they are, guaranteeing that a replay with the same key is identical byte for byte.
func SuccessRaw(c *gin.Context, raw []byte) {
	Success(c, json.RawMessage(raw))
}

// Error returns a business failure envelope; when the call has been located the convergence information is attached (client handling principle 4 in the response-code document).
func Error(c *gin.Context, e *xerror.BizError) {
	var data any
	if e.CallID != "" {
		data = res.CallErrorData{
			CallID: e.CallID, State: string(e.State), StateVersion: e.StateVersion,
		}
	}
	c.JSON(http.StatusOK, res.Result[any]{Code: int(e.Code), Msg: msgFor(c, e.Code), Data: data})
}

// AbortWith is for middlewares: it writes a failure envelope and terminates further processing. diag is an internal diagnostic string and goes to logs only.
// The caller has already logged the reason at its level; this line (DEBUG, with the trace ids) only records the abort.
func AbortWith(c *gin.Context, code xerror.Code, diag string) {
	ac := apicontext.NewApiContext(c)
	log.WithTraceIds(ac.GetTraceId(), ac.GetRootTraceId()).Debugf("[HTTP] abort %s code=%d: %s", c.Request.URL.Path, code, diag)
	c.AbortWithStatusJSON(http.StatusOK, res.Result[any]{Code: int(code), Msg: msgFor(c, code)})
}
