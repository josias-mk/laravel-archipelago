package trustedidentity

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSignsTheSubjectAndItsExpiry(t *testing.T) {
	now := time.Unix(1794050000, 0)

	identity, err := Sign(42, now, 60*time.Second, "another-secret")
	if err != nil {
		t.Fatal(err)
	}

	payload, signature, found := strings.Cut(identity, ".")
	if !found {
		t.Fatalf("X-Identity is {payload}.{signature}, got %q", identity)
	}

	mac := hmac.New(sha256.New, []byte("another-secret"))
	mac.Write([]byte(payload))
	if signature != hex.EncodeToString(mac.Sum(nil)) {
		t.Errorf("the signature is the hmac of the payload with the gateway's secret")
	}

	decoded, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		t.Fatal(err)
	}

	var claims map[string]int64
	if err := json.Unmarshal(decoded, &claims); err != nil {
		t.Fatal(err)
	}
	if claims["sub"] != 42 || claims["exp"] != 1794050060 {
		t.Errorf("claims = %v, want sub 42 and exp 1794050060", claims)
	}
}
