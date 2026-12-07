package rpc

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestSignsTheCallAsTheServicesVerifyIt(t *testing.T) {
	now := time.Unix(1794050000, 0)
	var path, body string
	var header http.Header

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		path, body, header = r.URL.Path, string(raw), r.Header
		w.Write([]byte("42"))
	}))
	defer server.Close()

	client := Client{Host: server.URL, Secret: "a-secret", HTTP: server.Client()}
	answer, ok := client.Call("iam", 1, "find-user-by-token", map[string]any{"token": "k3J"}, now)

	if !ok || string(answer) != "42" {
		t.Fatalf("answer = %q, %v; want 42", answer, ok)
	}
	if path != "/iam/rpc/1/find-user-by-token" {
		t.Errorf("path = %q", path)
	}
	if body != `{"payload":{"token":"k3J"}}` {
		t.Errorf("body = %q", body)
	}
	if header.Get("X-Rpc-Timestamp") != strconv.FormatInt(now.Unix(), 10) {
		t.Errorf("timestamp = %q", header.Get("X-Rpc-Timestamp"))
	}

	var context map[string]string
	if err := json.Unmarshal([]byte(header.Get("X-Rpc-Context")), &context); err != nil || len(context["call-id"]) != 36 {
		t.Errorf("context = %q, want a call-id", header.Get("X-Rpc-Context"))
	}

	mac := hmac.New(sha256.New, []byte("a-secret"))
	mac.Write([]byte(strings.Join([]string{header.Get("X-Rpc-Timestamp"), path, body, header.Get("X-Rpc-Context")}, "\n")))
	if header.Get("X-Rpc-Signature") != hex.EncodeToString(mac.Sum(nil)) {
		t.Errorf("the signature is hmac(secret, timestamp, path, body, context) joined by newlines")
	}
}

func TestAnswers404AsNothing(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	client := Client{Host: server.URL, Secret: "a-secret", HTTP: server.Client()}

	if _, ok := client.Call("iam", 1, "find-user-by-token", map[string]any{"token": "never-given"}, time.Now()); ok {
		t.Error("a 404 means iam knows no such token")
	}
}

func TestAnEachCallHasANewCallID(t *testing.T) {
	seen := map[string]bool{}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen[r.Header.Get("X-Rpc-Context")] = true
		w.Write([]byte("1"))
	}))
	defer server.Close()

	client := Client{Host: server.URL, Secret: "a-secret", HTTP: server.Client()}
	client.Call("iam", 1, "find-user-by-token", map[string]any{"token": "k3J"}, time.Now())
	client.Call("iam", 1, "find-user-by-token", map[string]any{"token": "k3J"}, time.Now())

	if len(seen) != 2 {
		t.Errorf("RejectReplays refuses a call-id seen twice: got %d distinct contexts for 2 calls", len(seen))
	}
}
