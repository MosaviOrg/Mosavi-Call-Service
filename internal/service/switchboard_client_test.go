package service

import (
	"encoding/json"
	"testing"

	commonEncrypt "github.com/MosaviOrg/Mosavi-Go-Common/encrypt"
	"github.com/nbd-wtf/go-nostr"
)

// The Switchboard connection field has the form <deviceUUID>_<RFC3339Nano>: every reconnect of the same device takes one entry.
const (
	devA1 = "11111111-1111-1111-1111-111111111111_2026-08-21T10:00:00.111111111+09:00"
	devB1 = "22222222-2222-2222-2222-222222222222_2026-08-21T10:01:00.333333333+09:00"
	uuidA = "11111111-1111-1111-1111-111111111111"
)

// Downlink encryption round trip: encrypt_key can be opened by the target, data is a JSON string of the ciphertext,
// and what is decrypted matches the original event payload: decrypting WS data and decrypting an HTTP encrypted response are the same code path for the client.
func TestEncryptForwardDataRoundTrip(t *testing.T) {
	const (
		serverPriv = "b715f779a29e92d2d61f13e8542345f68a89f9618a7edc450f0d10410ef2b5a0"
		clientPriv = "fb7b67092022ab4482215cda6839791262bad2227916a1d829518b569660ab28"
	)
	clientPub, err := nostr.GetPublicKey(clientPriv)
	if err != nil {
		t.Fatal(err)
	}
	serverPub, err := nostr.GetPublicKey(serverPriv)
	if err != nil {
		t.Fatal(err)
	}

	plain := json.RawMessage(`{"cmd":"call.incoming","data":{"callId":"c1","chatType":1},"occurredAt":1}`)
	ct, ek, err := encryptForwardData(plain, clientPub, serverPriv)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	if ek == "" {
		t.Fatal("encrypt_key must not be empty")
	}
	var ctStr string
	if err := json.Unmarshal(ct, &ctStr); err != nil {
		t.Fatalf("data must be a JSON string of the ciphertext: %v (%s)", err, ct)
	}
	// NIP-44 symmetry: the client decrypts with (serverPub, clientPriv), equivalent to the server encrypting with (clientPub, serverPriv).
	got, err := commonEncrypt.HybridDecryptAES(ek, ctStr, serverPub, clientPriv)
	if err != nil {
		t.Fatalf("client decrypt: %v", err)
	}
	if string(got) != string(plain) {
		t.Fatalf("the round trip is inconsistent: %s", got)
	}
}
