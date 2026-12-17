package config

import (
	"strings"
	"testing"
)

// testPrivateKey is a freshly generated secp256k1 private key used only by these tests.
const testPrivateKey = "9b0cf379ecc36f41ba00efe91f52f0a4eb411e855125a828a91e234f59e5e3b9"

// A configured private key that cannot be used stops start-up, and the error never quotes the key.
func TestValidateRejectsUnusablePrivateKeys(t *testing.T) {
	bad := map[string]string{
		"too short":   "abcd",
		"not hex":     strings.Repeat("zz", 32),
		"zero":        strings.Repeat("0", 64),
		"order n":     "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141",
		"above n":     strings.Repeat("f", 64),
		"65 chars":    testPrivateKey + "0",
		"upper order": "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141",
		"with spaces": " " + testPrivateKey + " ",
	}
	for name, key := range bad {
		for _, field := range []string{"basic.MosaviServiceNsec", "nostr.RequestPrikey"} {
			e := validBase()
			e.Stream = validStream()
			if field == "basic.MosaviServiceNsec" {
				e.Basic.MosaviServiceNsec = key
			} else {
				e.Nostr.RequestPrikey = key
			}
			err := e.Validate()
			if err == nil || !strings.Contains(err.Error(), field) {
				t.Fatalf("%s in %s: want a start-up error naming the field, got %v", name, field, err)
			}
			if len(key) >= 8 && strings.Contains(strings.ToLower(err.Error()), strings.ToLower(key[:8])) {
				t.Fatalf("%s in %s: the error must not quote the key: %v", name, field, err)
			}
		}
	}
}

func TestValidateAcceptsUsableOrEmptyPrivateKeys(t *testing.T) {
	for _, key := range []string{"", testPrivateKey, strings.ToUpper(testPrivateKey)} {
		e := validBase()
		e.Stream = validStream()
		e.Basic.MosaviServiceNsec, e.Nostr.RequestPrikey = key, key
		if err := e.Validate(); err != nil {
			t.Fatalf("key %q: unexpected error %v", key, err)
		}
	}
}
