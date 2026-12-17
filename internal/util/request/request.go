// Package request generates the signature headers of MOSS API requests (the existing format, shared with the
// util/request of other Mosavi services character for character; the only difference is described in the timestamp comment of MossApiReqHeaderParse).
package request

import (
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/gin-gonic/gin"
	"github.com/go-playground/validator/v10"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/xerror"
)

// validate reads the binding tag, with the same rules as gin / PathParser: validator by default reads the validate tag,
// while the req structs use binding, so request body validation would never take effect (VE-001 would never be triggered).
var validate = func() *validator.Validate {
	v := validator.New()
	v.SetTagName("binding")
	return v
}()

// MossApiReqHeaderParse generates the three signature headers Pubkey / Sign / Timestamp.
//
// path must **include the query string** (the Path field verified by the gateway includes the query);
// userAgent is always passed empty: there is no User-Agent in the gateway signParams,
// and a non-empty value makes the local side and the gateway compute different signatures and verification fails.
//
// The only difference from the existing format: the timestamp is taken from the local clock and the gateway /v1/timestamp is no longer requested synchronously every time.
// Call setup is a hot path, and that extra round trip would be added directly to the API latency; the internal API version
// (MossInternalApiReqHeaderParse) already uses the local clock, so there is precedent.
// Cost: it depends on the local clock and the gateway clock being synchronized (the gateway rejects when abs(now-ts) > TimeOut).
func MossApiReqHeaderParse(env config.Env, method, path, userAgent string, data map[string]any) (map[string]string, error) {
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	dataStr, err := jsonStringify(sortObjectKeys(data))
	if err != nil {
		return nil, fmt.Errorf("failed to stringify data: %w", err)
	}

	reqHeaders := map[string]string{
		"Pubkey":     env.Moss.ApiRequestPubkey,
		"Timestamp":  timestamp,
		"User-Agent": userAgent,
	}
	if userAgent == "" {
		delete(reqHeaders, "User-Agent")
	}
	for key, value := range map[string]string{"Method": method, "Path": path, "Data": dataStr} {
		reqHeaders[key] = value
	}

	signParams := genSignParamsMD5(reqHeaders, env.Moss.ApiRequestToken)
	sign, err := signMessage(signParams, env.Moss.ApiRequestPrikey)
	if err != nil {
		return nil, fmt.Errorf("failed to sign message: %w", err)
	}
	return map[string]string{
		"Pubkey":    env.Moss.ApiRequestPubkey,
		"Sign":      sign,
		"Timestamp": timestamp,
	}, nil
}

// genSignParamsMD5 joins "k=v&" in lexicographic key order, appends "Token=<token>", and takes the MD5 hex.
func genSignParamsMD5(obj map[string]string, apiKey string) string {
	keys := make([]string, 0, len(obj))
	for key := range obj {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var queryString strings.Builder
	for _, key := range keys {
		queryString.WriteString(fmt.Sprintf("%s=%v&", key, obj[key]))
	}
	queryString.WriteString(fmt.Sprintf("Token=%s", apiKey))

	hash := md5.Sum([]byte(queryString.String()))
	return hex.EncodeToString(hash[:])
}

// signMessage takes sha256 of the MD5 hex string itself and signs it with a secp256k1 private key using BIP-340 Schnorr.
func signMessage(message string, privateKey string) (string, error) {
	privateKeyBytes, err := hex.DecodeString(privateKey)
	if err != nil {
		// The hex error text quotes the offending byte of the key, so it is not passed on.
		return "", errors.New("private key is not valid hex")
	}
	privKey, _ := btcec.PrivKeyFromBytes(privateKeyBytes)

	hash := sha256.Sum256([]byte(message))
	signature, err := schnorr.Sign(privKey, hash[:])
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(signature.Serialize()), nil
}

// sortObjectKeys keeps the existing way of writing. Note: a Go map itself is unordered, and what really takes effect is the behaviour of json.Marshal
// of emitting a map in lexicographic key order.
func sortObjectKeys(data map[string]any) map[string]any {
	sortedData := make(map[string]any, len(data))
	keys := make([]string, 0, len(data))
	for key := range data {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		sortedData[key] = data[key]
	}
	return sortedData
}

func jsonStringify(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// BodyParser parses and validates a JSON request body (gin binding tags take effect).
// It belongs to the same family as the QueryParser / PathParser of the other Mosavi HTTP services: any parse failure is mapped to a parameter validation error,
// and controllers no longer hand-write json.Unmarshal and empty checks.
func BodyParser[T any](c *gin.Context, body []byte) (T, *xerror.BizError) {
	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		return out, xerror.Errf(xerror.CodeInvalidParam, "malformed json body")
	}
	if err := validate.Struct(out); err != nil {
		return out, xerror.Errf(xerror.CodeInvalidParam, "invalid params: "+err.Error())
	}
	return out, nil
}

// PathParser parses and validates path parameters (uri tags take effect).
func PathParser[T any](c *gin.Context) (T, *xerror.BizError) {
	var out T
	if err := c.ShouldBindUri(&out); err != nil {
		return out, xerror.Errf(xerror.CodeInvalidParam, "invalid path params: "+err.Error())
	}
	return out, nil
}
