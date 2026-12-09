package broadcast

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const secretKey = "sb_secret_super_private_publisher_key_value"

type captured struct {
	method string
	path   string
	header http.Header
	body   map[string]any
}

func server(t *testing.T, status int, headers map[string]string) (*httptest.Server, *captured) {
	t.Helper()
	got := &captured{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.method, got.path, got.header = r.Method, r.URL.Path, r.Header.Clone()
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &got.body)
		for k, v := range headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

func message(event, key, value string) Message {
	return Message{Topic: "notifications:9d5e7f6c-0000-4000-8000-000000000001", Event: event, Payload: map[string]string{key: value}}
}

func TestInboxChangedPayloadCarriesOnlyTheNotificationID(t *testing.T) {
	srv, got := server(t, http.StatusAccepted, nil)
	client := NewSupabase(srv.URL, secretKey, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))

	if err := client.Send(context.Background(), message("inbox_changed", "notificationId", "n-1")); err != nil {
		t.Fatalf("send: %v", err)
	}
	if got.method != http.MethodPost || got.path != "/realtime/v1/api/broadcast" {
		t.Fatalf("unexpected request %s %s", got.method, got.path)
	}
	messages, _ := got.body["messages"].([]any)
	if len(messages) != 1 {
		t.Fatalf("expected one message, got %v", got.body)
	}
	m := messages[0].(map[string]any)
	if m["private"] != true {
		t.Errorf("message must be private: %v", m)
	}
	if m["topic"] != "notifications:9d5e7f6c-0000-4000-8000-000000000001" || m["event"] != "inbox_changed" {
		t.Errorf("unexpected topic/event: %v", m)
	}
	payload := m["payload"].(map[string]any)
	if len(payload) != 1 || payload["notificationId"] != "n-1" {
		t.Errorf("payload must contain only notificationId: %v", payload)
	}
	if got.header.Get("Content-Type") != "application/json" {
		t.Errorf("content type %q", got.header.Get("Content-Type"))
	}
}

func TestActivityLikePayloadCarriesOnlyThePostID(t *testing.T) {
	srv, got := server(t, http.StatusAccepted, nil)
	client := NewSupabase(srv.URL, secretKey, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := client.Send(context.Background(), message("activity_like", "postId", "p-1")); err != nil {
		t.Fatal(err)
	}
	m := got.body["messages"].([]any)[0].(map[string]any)
	payload := m["payload"].(map[string]any)
	if len(payload) != 1 || payload["postId"] != "p-1" || m["event"] != "activity_like" {
		t.Errorf("unexpected like message: %v", m)
	}
}

func TestTheServerHeldKeyAuthenticatesTheRequest(t *testing.T) {
	srv, got := server(t, http.StatusAccepted, nil)
	client := NewSupabase(srv.URL, secretKey, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := client.Send(context.Background(), message("inbox_changed", "notificationId", "n")); err != nil {
		t.Fatal(err)
	}
	if got.header.Get("apikey") != secretKey {
		t.Errorf("the publisher key must authenticate the request")
	}
	if got.header.Get("Authorization") != "" {
		t.Errorf("an sb_secret_ key is not a JWT and must not be sent as a Bearer token")
	}
}

func TestALegacyJWTKeyIsAlsoSentAsABearerToken(t *testing.T) {
	srv, got := server(t, http.StatusAccepted, nil)
	legacy := "eyJhbGciOiJIUzI1NiJ9.legacy.service-role"
	client := NewSupabase(srv.URL, legacy, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := client.Send(context.Background(), message("inbox_changed", "notificationId", "n")); err != nil {
		t.Fatal(err)
	}
	if got.header.Get("apikey") != legacy || got.header.Get("Authorization") != "Bearer "+legacy {
		t.Errorf("a legacy JWT key goes in both headers")
	}
}

func TestTimeoutIsBoundedAndReportedWithoutLeakingTheCredential(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	var logs bytes.Buffer
	client := NewSupabase(srv.URL, secretKey, 150*time.Millisecond, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))

	started := time.Now()
	err := client.Send(context.Background(), message("inbox_changed", "notificationId", "n"))
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("send must give up quickly, took %s", elapsed)
	}
	var sendErr *SendError
	if !errors.As(err, &sendErr) || sendErr.Code != "timeout" {
		t.Fatalf("expected a timeout SendError, got %#v", err)
	}
	if strings.Contains(err.Error(), secretKey) || strings.Contains(logs.String(), secretKey) {
		t.Errorf("the credential leaked into an error or log")
	}
}

func TestFailuresCarryAStatusCodeAndRetryAfter(t *testing.T) {
	srv, _ := server(t, http.StatusTooManyRequests, map[string]string{"Retry-After": "7"})
	var logs bytes.Buffer
	client := NewSupabase(srv.URL, secretKey, time.Second, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	err := client.Send(context.Background(), message("inbox_changed", "notificationId", "n"))
	var sendErr *SendError
	if !errors.As(err, &sendErr) {
		t.Fatalf("expected SendError, got %v", err)
	}
	if sendErr.Status != 429 || sendErr.Code != "http_429" || sendErr.RetryAfter != 7*time.Second {
		t.Errorf("unexpected error details: %+v", sendErr)
	}
	if strings.Contains(logs.String(), secretKey) || strings.Contains(err.Error(), secretKey) {
		t.Errorf("credential leaked")
	}
}

func TestServerErrorsAreRetryableFailures(t *testing.T) {
	srv, _ := server(t, http.StatusBadGateway, nil)
	client := NewSupabase(srv.URL, secretKey, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))
	var sendErr *SendError
	if err := client.Send(context.Background(), message("inbox_changed", "notificationId", "n")); !errors.As(err, &sendErr) || sendErr.Code != "http_502" {
		t.Fatalf("expected http_502, got %v", err)
	}
}

func TestNoopAcceptsEverythingAndRecordsNothingExternal(t *testing.T) {
	if err := (Noop{}).Send(context.Background(), message("inbox_changed", "notificationId", "n")); err != nil {
		t.Fatal(err)
	}
}

func TestARedirectIsNeverFollowedSoTheKeyStaysOnTheConfiguredHost(t *testing.T) {
	leaked := false
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked = true
	}))
	t.Cleanup(elsewhere.Close)
	srv, _ := server(t, http.StatusTemporaryRedirect, map[string]string{"Location": elsewhere.URL})
	client := NewSupabase(srv.URL, secretKey, time.Second, slog.New(slog.NewTextHandler(io.Discard, nil)))

	err := client.Send(context.Background(), message("inbox_changed", "notificationId", "n-1"))
	var failure *SendError
	if !errors.As(err, &failure) || failure.Code != "redirect" {
		t.Fatalf("expected a redirect failure, got %v", err)
	}
	if leaked {
		t.Fatal("the redirect target was contacted")
	}
}

func TestValidateURL(t *testing.T) {
	good := []string{"https://abc.supabase.co", "https://abc.supabase.co/", "http://localhost:54321"}
	bad := []string{"", "abc.supabase.co", "http://abc.supabase.co", "https://abc.supabase.co/x", "https://abc.supabase.co?a=1"}
	for _, u := range good {
		if err := ValidateURL(u); err != nil {
			t.Errorf("%q: %v", u, err)
		}
	}
	for _, u := range bad {
		if ValidateURL(u) == nil {
			t.Errorf("%q should be rejected", u)
		}
	}
}
