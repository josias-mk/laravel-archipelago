// Package gatewayauth is a Traefik middleware that authenticates each request once, at the gateway, and sends
// the service the X-Identity it trusts.
//
// The client's token is opaque: iam answers which user it opens, over RPC (the message FindUserByToken),
// on every request, so a token iam forgot stops at once. The gateway signs `{sub, exp}` with its own secret.
package gatewayauth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/acme/gatewayauth/rpc"
	"github.com/acme/gatewayauth/trustedidentity"
)

// Config is the middleware's settings, from Traefik's dynamic configuration.
type Config struct {
	// Where iam answers its messages over RPC, and the secret every service signs them with.
	Rpc       string `json:"rpc,omitempty"`
	RpcSecret string `json:"rpcSecret,omitempty"`
	// The secret that signs X-Identity, the same in every service (GATEWAY_SECRET).
	GatewaySecret string `json:"gatewaySecret,omitempty"`
	Header        string `json:"header,omitempty"`
	// Seconds an X-Identity lives.
	IdentityTTL int `json:"identityTtl,omitempty"`
	// Seconds the gateway waits for iam.
	RpcTimeout int `json:"rpcTimeout,omitempty"`
}

// CreateConfig gives the defaults.
func CreateConfig() *Config {
	return &Config{Header: "X-Identity", IdentityTTL: 60, RpcTimeout: 3}
}

type auth struct {
	next   http.Handler
	config *Config
	iam    rpc.Client
}

// New builds the middleware.
func New(_ context.Context, next http.Handler, config *Config, _ string) (http.Handler, error) {
	if config.Rpc == "" || config.RpcSecret == "" || config.GatewaySecret == "" {
		return nil, errors.New("gatewayauth: rpc, rpcSecret and gatewaySecret are required")
	}

	return &auth{
		next:   next,
		config: config,
		iam:    rpc.Client{Host: config.Rpc, Secret: config.RpcSecret, HTTP: &http.Client{Timeout: time.Duration(config.RpcTimeout) * time.Second}},
	}, nil
}

func (a *auth) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	// The client's own X-Identity is never trusted.
	req.Header.Del(a.config.Header)

	identity := a.identity(req.Header.Get("Authorization"))
	if identity == "" {
		rw.WriteHeader(http.StatusUnauthorized)
		return
	}

	req.Header.Set(a.config.Header, identity)
	a.next.ServeHTTP(rw, req)
}

func (a *auth) identity(authorization string) string {
	token := strings.TrimPrefix(authorization, "Bearer ")
	if token == "" || token == authorization {
		return ""
	}

	answer, ok := a.iam.Call("iam", 1, "find-user-by-token", map[string]any{"token": token}, time.Now())
	if !ok {
		return ""
	}

	var id int64
	if json.Unmarshal(answer, &id) != nil {
		return ""
	}

	identity, err := trustedidentity.Sign(id, time.Now(), time.Duration(a.config.IdentityTTL)*time.Second, a.config.GatewaySecret)
	if err != nil {
		return ""
	}

	return identity
}
