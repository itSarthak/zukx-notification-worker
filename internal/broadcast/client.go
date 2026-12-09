// Package broadcast sends private Supabase Realtime Broadcast messages.
package broadcast

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Message is one broadcast. Payloads carry identifiers only; titles, excerpts and actors are
// fetched by the browser from its own inbox.
type Message struct {
	Topic   string
	Event   string
	Payload map[string]string
}

// Broadcaster delivers a message to the provider.
type Broadcaster interface {
	Send(ctx context.Context, m Message) error
}

// SendError describes a failed send without ever including a credential.
type SendError struct {
	Status     int
	Code       string
	RetryAfter time.Duration
}

func (e *SendError) Error() string { return "broadcast failed: " + e.Code }

// Noop accepts every message. It is the default for local development and tests.
type Noop struct{}

func (Noop) Send(context.Context, Message) error { return nil }

// Supabase publishes through the Realtime HTTP broadcast endpoint with a server-held key.
type Supabase struct {
	url     string
	key     string
	timeout time.Duration
	http    *http.Client
	logger  *slog.Logger
}

// ValidateURL accepts only a bare project origin over HTTPS. Plain HTTP is allowed for a local
// gateway, so the publisher key never travels in cleartext to a real host.
func ValidateURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("SUPABASE_URL must be a plain origin such as https://<project>.supabase.co")
	}
	if u.Path != "" && u.Path != "/" {
		return errors.New("SUPABASE_URL must not include a path")
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		switch u.Hostname() {
		case "localhost", "127.0.0.1", "::1", "host.docker.internal", "supabase-gateway":
			return nil
		}
		return errors.New("SUPABASE_URL must use https except for a local gateway")
	}
	return errors.New("SUPABASE_URL must use https")
}

// NewSupabase returns a client whose every request is bounded by timeout.
func NewSupabase(baseURL, key string, timeout time.Duration, logger *slog.Logger) *Supabase {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &Supabase{
		url:     strings.TrimRight(baseURL, "/") + "/realtime/v1/api/broadcast",
		key:     key,
		timeout: timeout,
		// Never follow a redirect: the key headers must not leave the configured origin.
		http: &http.Client{
			Timeout:       timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		logger: logger,
	}
}

type wireMessage struct {
	Topic   string            `json:"topic"`
	Event   string            `json:"event"`
	Private bool              `json:"private"`
	Payload map[string]string `json:"payload"`
}

func (s *Supabase) Send(ctx context.Context, m Message) error {
	body, err := json.Marshal(struct {
		Messages []wireMessage `json:"messages"`
	}{Messages: []wireMessage{{Topic: m.Topic, Event: m.Event, Private: true, Payload: m.Payload}}})
	if err != nil {
		return &SendError{Code: "encode"}
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return &SendError{Code: "request"}
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("apikey", s.key)
	// The new sb_secret_ keys are not JWTs and belong in apikey alone; a legacy JWT key also goes in
	// the Authorization header.
	if !strings.HasPrefix(s.key, "sb_secret_") && !strings.HasPrefix(s.key, "sb_publishable_") {
		request.Header.Set("Authorization", "Bearer "+s.key)
	}

	response, err := s.http.Do(request)
	if err != nil {
		// The transport error can echo the URL; report only a coarse, credential-free code.
		code := "network"
		var netErr net.Error
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
			code = "timeout"
		}
		s.logger.Debug("broadcast not delivered", "event", m.Event, "code", code)
		return &SendError{Code: code}
	}
	defer response.Body.Close()
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return nil
	}
	code := fmt.Sprintf("http_%d", response.StatusCode)
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		code = "redirect"
	}
	failure := &SendError{
		Status:     response.StatusCode,
		Code:       code,
		RetryAfter: retryAfter(response.Header.Get("Retry-After")),
	}
	s.logger.Debug("broadcast rejected", "event", m.Event, "status", response.StatusCode)
	return failure
}

func retryAfter(value string) time.Duration {
	seconds, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil || seconds < 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}
