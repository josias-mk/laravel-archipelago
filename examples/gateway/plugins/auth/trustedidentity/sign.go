// Package trustedidentity writes the X-Identity the services check: `{payload}.{hmac}`, the payload being
// `{"sub": id, "exp": seconds}` as base64url JSON, signed with the gateway's secret.
package trustedidentity

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Sign returns the X-Identity of a user, valid until now plus ttl.
func Sign(id int64, now time.Time, ttl time.Duration, secret string) (string, error) {
	encoded, err := json.Marshal(map[string]any{"sub": id, "exp": now.Add(ttl).Unix()})
	if err != nil {
		return "", err
	}

	payload := base64.RawURLEncoding.EncodeToString(encoded)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payload))

	return payload + "." + hex.EncodeToString(mac.Sum(nil)), nil
}
