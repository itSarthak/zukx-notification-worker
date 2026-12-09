package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func baseEnv(t *testing.T) {
	t.Helper()
	t.Setenv("WORKER_DATABASE_URL", "postgres://u:p@localhost/db")
	t.Setenv("WORKER_BROADCASTER", "noop")
	t.Setenv("SUPABASE_URL", "")
	t.Setenv("SUPABASE_PUBLISHER_KEY", "")
	for _, name := range []string{"WORKER_BATCH_SIZE", "WORKER_SEND_TIMEOUT", "WORKER_LEASE", "WORKER_POLL_INTERVAL"} {
		t.Setenv(name, "")
	}
}

func TestDefaultsFitTheirOwnLease(t *testing.T) {
	baseEnv(t)
	c, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if c.batch != 10 || c.sendTimeout.Seconds() != 3 || c.lease.Seconds() != 60 {
		t.Fatalf("unexpected defaults: %+v", c)
	}
}

func TestThePollIntervalDefaultsToTwelveSecondsAndKeepsItsFloor(t *testing.T) {
	baseEnv(t)
	c, err := loadConfig()
	if err != nil || c.poll != 12*time.Second {
		t.Fatalf("poll=%v err=%v", c.poll, err)
	}
	t.Setenv("WORKER_POLL_INTERVAL", "50ms")
	if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), "WORKER_POLL_INTERVAL") {
		t.Fatalf("expected the floor to hold, got %v", err)
	}
}

func TestALeaseTooShortForTheBatchIsRejectedByName(t *testing.T) {
	baseEnv(t)
	t.Setenv("WORKER_BATCH_SIZE", "20")
	t.Setenv("WORKER_SEND_TIMEOUT", "5s")
	t.Setenv("WORKER_LEASE", "30s")
	_, err := loadConfig()
	if err == nil || !strings.Contains(err.Error(), "WORKER_LEASE") {
		t.Fatalf("expected a WORKER_LEASE error, got %v", err)
	}
}

func TestBatchAndTimeoutBoundsAreChecked(t *testing.T) {
	for name, value := range map[string]string{
		"WORKER_BATCH_SIZE":   "0",
		"WORKER_SEND_TIMEOUT": "10ms",
	} {
		baseEnv(t)
		t.Setenv(name, value)
		if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s=%s should be rejected by name, got %v", name, value, err)
		}
	}
}

func TestTheBroadcasterMustBeChosenExplicitly(t *testing.T) {
	baseEnv(t)
	t.Setenv("WORKER_BROADCASTER", "")
	if _, err := loadConfig(); err == nil || !strings.Contains(err.Error(), "WORKER_BROADCASTER is required") {
		t.Fatalf("an unset broadcaster must be refused, got %v", err)
	}
}

func TestSupabaseNeedsAnHTTPSOriginExceptForALocalGateway(t *testing.T) {
	for url, ok := range map[string]bool{
		"https://abc.supabase.co":         true,
		"http://abc.supabase.co":          false,
		"http://127.0.0.1:54321":          true,
		"http://supabase-gateway:8000":    true,
		"https://abc.supabase.co/rest/v1": false,
		"ftp://abc.supabase.co":           false,
		"https://u:p@abc.supabase.co":     false,
	} {
		baseEnv(t)
		t.Setenv("WORKER_BROADCASTER", "supabase")
		t.Setenv("SUPABASE_URL", url)
		t.Setenv("SUPABASE_PUBLISHER_KEY", "sb_secret_x")
		_, err := loadConfig()
		if ok && err != nil {
			t.Errorf("%s should be accepted: %v", url, err)
		}
		if !ok && err == nil {
			t.Errorf("%s should be rejected", url)
		}
	}
}

func TestHealthPingsAreCachedSoProbesDoNotHitTheDatabaseEveryTime(t *testing.T) {
	calls := 0
	probe := &cachedPing{ttl: time.Hour, ping: func(context.Context) error { calls++; return nil }}
	for i := 0; i < 5; i++ {
		if !probe.ok(context.Background()) {
			t.Fatal("expected healthy")
		}
	}
	if calls != 1 {
		t.Fatalf("expected one database check, got %d", calls)
	}
	down := &cachedPing{ttl: time.Hour, ping: func(context.Context) error { return errors.New("down") }}
	if down.ok(context.Background()) {
		t.Fatal("expected unhealthy")
	}
}
