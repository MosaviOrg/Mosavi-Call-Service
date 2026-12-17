package middlewares

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	commonEncrypt "github.com/MosaviOrg/Mosavi-Go-Common/encrypt"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/util/response"
)

// HeaderContentEK is the handshake header of encrypted transport: the AES key wrapped with NIP-44.
// The value is the same as in the other Mosavi HTTP services (all lower case), so one client implementation fits all.
const HeaderContentEK = "x-content-ek"

// MaxEncryptedBodyBytes bounds the ciphertext of an encrypted request body (base64 text). The controllers accept at most
// 1 MiB of plaintext JSON; its ciphertext is about 4/3 of that (base64 of AES-CBC), so 2 MiB covers every request a
// controller can accept. A larger body is refused with CodeInvalidParam before it is read.
const MaxEncryptedBodyBytes = 2 << 20

// SkipGzipForEncrypt makes encrypted requests bypass Gzip. **It must be attached before Gzip.**
//
// What happens with the wrong order: Gzip first compresses the response into a gzip stream and writes Content-Encoding: gzip,
// and Encrypt then encrypts that blob of compressed bytes as plaintext. The client decrypts it and gets gzip bytes but parses them as JSON,
// while neither middleware reports an error and the logs stay silent.
//
// The condition must be exactly the same as in Encrypt (both look only at the ek header), otherwise there would be a combination of "compression skipped but not encrypted"
// or the other way round.
func SkipGzipForEncrypt() gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.GetHeader(HeaderContentEK) != "" {
			// The Gzip middleware decides by Accept-Encoding whether to compress, so deleting that header lets it pass through.
			c.Request.Header.Del("Accept-Encoding")
		}
		c.Next()
	}
}

// Encrypt is the encrypted-transport middleware of the client-facing API (NIP-44 wrapped AES key + AES-encrypted body).
//
// **Decided per request, not per endpoint**: a request carrying x-content-ek is encrypted / decrypted, one without it is plaintext.
// The same endpoint supports both kinds of clients and no separate route group is needed for encryption.
//
//	write methods (POST/PUT/PATCH) with a non-empty body: decrypt the request + encrypt the response
//	the rest (GET, and empty-body POSTs such as /accept /end): encrypt the response only
//
// ⚠️ An empty body is not a decryption failure: most POSTs in the contract have no request body at all, so when an encrypted client calls them
// there is nothing to encrypt and it only sends the ek header to declare "please encrypt the response". Handling it as "a POST must be decrypted" would
// reject all such perfectly valid requests with 6409, and the encrypted client would be unable to use these endpoints at all.
// The rule must be "decrypt only when there is ciphertext".
//
// # Notes
//
//  1. **No client version check**: "does the request carry the ek header" is the only switch, the same for every client.
//  2. The attachment order is the same as in the channel service: SkipGzipForEncrypt must come before Gzip, see the comment of that function.
//
// # Where it is attached
//
// It is attached **before** Auth: it reads the peer public key from the Pubkey header itself (the same source as Auth), so that even
// the error response of a failed authentication is encrypted. If it were attached after Auth, the client would need a separate
// plaintext parsing path for 401: once encrypted transport has an exception, the client handling must branch.
//
// An empty serverPrivateKey means encrypted transport is not configured: plaintext requests are handled as usual and requests carrying ek are rejected directly
// (without a key they cannot be decrypted, and an explicit error is better than silently treating them as plaintext).
// encryptRejectLog / encryptConfigLog aggregate the per-request lines of refused encrypted requests: at most one WARN
// per minute (with the number held back), the others at DEBUG. A burst means a broken client or probing; one request
// is a client error.
var (
	encryptRejectLog = log.NewLimiter(time.Minute)
	encryptConfigLog = log.NewLimiter(time.Minute)
)

func Encrypt(serverPrivateKey string) gin.HandlerFunc {
	return func(c *gin.Context) {
		ek := c.GetHeader(HeaderContentEK)
		if ek == "" {
			c.Next() // plaintext client
			return
		}

		apiCtx := apicontext.NewApiContext(c)
		logger := log.WithTraceIds(apiCtx.GetTraceId(), apiCtx.GetRootTraceId())

		// The public key comes from the Pubkey header (same source as Auth). The gateway has already verified the signature, so the value is trusted here.
		pubkey := c.GetHeader("Pubkey")
		if serverPrivateKey == "" || !hex64.MatchString(pubkey) {
			lim := encryptRejectLog
			if serverPrivateKey == "" {
				// Misconfiguration (also reported once at start-up): encrypted transport is not configured.
				lim = encryptConfigLog
			}
			lim.Warnf(logger, "[Encrypt] cannot handle the encrypted request path=%s hasKey=%t pubkeyOK=%t",
				c.Request.URL.Path, serverPrivateKey != "", hex64.MatchString(pubkey))
			response.AbortWith(c, xerror.CodeDecryptRequestFailed, "request decryption failed")
			return
		}

		if hasBody(c.Request.Method) {
			// The size is bounded before anything is read: the whole ciphertext is held in memory and decrypted, so an
			// unbounded body would let any signed caller make the service allocate as much as it sends.
			if c.Request.ContentLength > MaxEncryptedBodyBytes {
				encryptRejectLog.Warnf(logger, "[Encrypt] request body too large path=%s length=%d max=%d", c.Request.URL.Path, c.Request.ContentLength, MaxEncryptedBodyBytes)
				response.AbortWith(c, xerror.CodeInvalidParam, "request body too large")
				return
			}
			ciphertext, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, MaxEncryptedBodyBytes))
			if err != nil {
				var tooLarge *http.MaxBytesError
				if errors.As(err, &tooLarge) {
					encryptRejectLog.Warnf(logger, "[Encrypt] request body too large path=%s max=%d", c.Request.URL.Path, MaxEncryptedBodyBytes)
					response.AbortWith(c, xerror.CodeInvalidParam, "request body too large")
					return
				}
				// Usually the client went away while sending.
				logger.Debugf("[Encrypt] failed to read the request body path=%s: %s", c.Request.URL.Path, log.SafeErr(err))
				response.AbortWith(c, xerror.CodeDecryptRequestFailed, "request decryption failed")
				return
			}
			// An empty body has no ciphertext to decrypt (see the function comment): request decryption is skipped and only the response is encrypted.
			if len(ciphertext) > 0 {
				plaintext, err := commonEncrypt.HybridDecryptAES(ek, string(ciphertext), pubkey, serverPrivateKey)
				if err != nil {
					// Neither ciphertext nor key is logged, only the length: a decryption failure is investigated by "is there one, how long", not by the content.
					// The library error is not logged either: its text can quote the public key or a key value.
					encryptRejectLog.Warnf(logger, "[Encrypt] request decryption failed path=%s ct=%dB",
						c.Request.URL.Path, len(ciphertext))
					response.AbortWith(c, xerror.CodeDecryptRequestFailed, "request decryption failed")
					return
				}
				// After swapping in the plaintext, it goes to the following middlewares and the handler, and ShouldBind parses as usual.
				c.Request.Body = io.NopCloser(bytes.NewReader(plaintext))
				c.Request.ContentLength = int64(len(plaintext))
				c.Request.Header.Set("Content-Type", "application/json")
			}
		}

		ew := &encryptWriter{ResponseWriter: c.Writer, buf: &bytes.Buffer{}, status: http.StatusOK}
		c.Writer = ew

		c.Next()

		c.Writer = ew.ResponseWriter
		plain := ew.buf.Bytes()
		if len(plain) == 0 {
			c.Writer.WriteHeader(ew.status)
			return
		}

		wire, err := commonEncrypt.HybridEncryptAES(plain, pubkey, serverPrivateKey)
		if err != nil {
			// The response is never sent in plaintext: the handler's body is dropped and a plaintext error envelope without data
			// is returned instead. The server key is checked at start-up and the public key above, so this should not happen;
			// the library error is not logged (its text can quote key material).
			logger.Errorf("[Encrypt] response encryption failed, response withheld path=%s", c.Request.URL.Path)
			response.AbortWith(c, xerror.CodeInternalError, "response encryption failed")
			return
		}

		c.Writer.Header().Del("Content-Encoding")
		c.Header(HeaderContentEK, wire.Header.EK)
		c.Header("Content-Type", "text/plain; charset=utf-8")
		c.Writer.WriteHeader(ew.status)
		_, _ = c.Writer.Write([]byte(wire.Body.CT))
	}
}

func hasBody(method string) bool {
	return method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch
}

// encryptWriter captures the output of the handler into a buffer, and encrypts and writes it out as a whole after the handler finishes.
//
// Overriding the three exits Write / WriteString / WriteHeader is enough: every response of this service goes through
// c.JSON / c.AbortWithStatusJSON of util/response, or c.String of the webhook,
// and all of them end up in these three methods. ⚠️ Flush / Hijack are not overridden: if SSE or a WebSocket upgrade is ever added,
// such handlers would bypass the buffer and write directly, and they must be excluded from this middleware.
type encryptWriter struct {
	gin.ResponseWriter
	buf    *bytes.Buffer
	status int
}

func (w *encryptWriter) Write(b []byte) (int, error) { return w.buf.Write(b) }

func (w *encryptWriter) WriteString(s string) (int, error) { return w.buf.WriteString(s) }

func (w *encryptWriter) WriteHeader(code int) { w.status = code }
