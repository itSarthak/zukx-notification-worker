// Command worker polls the notification outbox and sends private Realtime signals.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zukx/notification-worker/internal/broadcast"
	"github.com/zukx/notification-worker/internal/outbox"
)

type config struct {
	databaseURL  string
	broadcaster  string
	supabaseURL  string
	publisherKey string
	healthPort   string
	poll         time.Duration
	maxConns     int32
	batch        int
	sendTimeout  time.Duration
	lease        time.Duration
}

func loadConfig() (config, error) {
	c := config{
		databaseURL:  os.Getenv("WORKER_DATABASE_URL"),
		broadcaster:  os.Getenv("WORKER_BROADCASTER"),
		supabaseURL:  os.Getenv("SUPABASE_URL"),
		publisherKey: os.Getenv("SUPABASE_PUBLISHER_KEY"),
		healthPort:   envOr("WORKER_HEALTH_PORT", "8080"),
	}
	var err error
	if c.poll, err = time.ParseDuration(envOr("WORKER_POLL_INTERVAL", "12s")); err != nil || c.poll < 100*time.Millisecond {
		return c, errors.New("WORKER_POLL_INTERVAL must be a duration of at least 100ms")
	}
	conns, err := strconv.Atoi(envOr("WORKER_DB_MAX_CONNS", "3"))
	if err != nil || conns < 1 || conns > 20 {
		return c, errors.New("WORKER_DB_MAX_CONNS must be between 1 and 20")
	}
	c.maxConns = int32(conns)
	if c.batch, err = strconv.Atoi(envOr("WORKER_BATCH_SIZE", "10")); err != nil || c.batch < 1 || c.batch > 100 {
		return c, errors.New("WORKER_BATCH_SIZE must be between 1 and 100")
	}
	if c.sendTimeout, err = time.ParseDuration(envOr("WORKER_SEND_TIMEOUT", "3s")); err != nil || c.sendTimeout < 200*time.Millisecond || c.sendTimeout > 30*time.Second {
		return c, errors.New("WORKER_SEND_TIMEOUT must be a duration between 200ms and 30s")
	}
	if c.lease, err = time.ParseDuration(envOr("WORKER_LEASE", "60s")); err != nil {
		return c, errors.New("WORKER_LEASE must be a duration such as 60s")
	}
	// A claimed row must stay leased until the batch could reach it, or another replica may take it
	// and send it twice.
	if need := time.Duration(c.batch)*c.sendTimeout + 15*time.Second; c.lease < need {
		return c, fmt.Errorf("WORKER_LEASE (%s) must be at least WORKER_BATCH_SIZE x WORKER_SEND_TIMEOUT + 15s (%s)", c.lease, need)
	}
	if c.databaseURL == "" {
		return c, errors.New("WORKER_DATABASE_URL is required")
	}
	// No default: "noop" reports every signal as sent, so choosing it must be deliberate.
	switch c.broadcaster {
	case "noop":
	case "supabase":
		if c.supabaseURL == "" || c.publisherKey == "" {
			return c, errors.New("WORKER_BROADCASTER=supabase needs SUPABASE_URL and SUPABASE_PUBLISHER_KEY")
		}
		if err := broadcast.ValidateURL(c.supabaseURL); err != nil {
			return c, err
		}
	case "":
		return c, errors.New("WORKER_BROADCASTER is required: set it to supabase, or to noop to accept signals without sending")
	default:
		return c, fmt.Errorf("WORKER_BROADCASTER must be noop or supabase, got %q", c.broadcaster)
	}
	return c, nil
}

// cachedPing answers health probes from a recent database check, so repeated requests cannot
// compete with delivery for the small connection pool.
type cachedPing struct {
	ping func(context.Context) error
	ttl  time.Duration
	mu   sync.Mutex
	at   time.Time
	up   bool
}

func (c *cachedPing) ok(ctx context.Context) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.at.IsZero() && time.Since(c.at) < c.ttl {
		return c.up
	}
	check, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	c.up = c.ping(check) == nil
	c.at = time.Now()
	return c.up
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		// The message never contains connection strings or keys: config errors name variables only.
		logger.Error("worker stopped", "error", err.Error())
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	poolConfig, err := pgxpool.ParseConfig(cfg.databaseURL)
	if err != nil {
		return errors.New("WORKER_DATABASE_URL is not a valid PostgreSQL URL")
	}
	poolConfig.MaxConns = cfg.maxConns
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return errors.New("could not create the database pool")
	}
	defer pool.Close()
	store := outbox.NewStore(pool)

	var sender broadcast.Broadcaster = broadcast.Noop{}
	if cfg.broadcaster == "supabase" {
		sender = broadcast.NewSupabase(cfg.supabaseURL, cfg.publisherKey, cfg.sendTimeout, logger)
	}
	worker := &outbox.Worker{
		Store:  store,
		Sender: sender,
		Policy: outbox.Policy{Delays: outbox.DefaultDelays, JitterFraction: 0.25, Rand: rand.Float64},
		Logger: logger,
		Lease:  cfg.lease,
		Batch:  cfg.batch,
	}

	// Health reports ok while the database answers and the polling loop is making progress. Every
	// delivered item counts as progress, so a slow provider cannot make a working batch look dead.
	var lastPoll atomic.Int64
	lastPoll.Store(time.Now().UnixNano())
	worker.Beat = func() { lastPoll.Store(time.Now().UnixNano()) }
	mux := http.NewServeMux()
	probe := &cachedPing{ping: store.Ping, ttl: 5 * time.Second}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		stale := time.Since(time.Unix(0, lastPoll.Load())) > 10*cfg.poll+cfg.sendTimeout+30*time.Second
		if stale || !probe.ok(r.Context()) {
			http.Error(w, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	server := &http.Server{Addr: ":" + cfg.healthPort, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("health server failed", "error", err.Error())
			stop()
		}
	}()

	logger.Info("worker started", "broadcaster", cfg.broadcaster, "poll", cfg.poll.String())
	poll := time.NewTicker(cfg.poll)
	defer poll.Stop()
	cleanup := time.NewTicker(time.Hour)
	defer cleanup.Stop()
	for {
		select {
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = server.Shutdown(shutdown)
			logger.Info("worker stopped")
			return nil
		case <-poll.C:
			// A full batch means more is probably waiting, so keep going instead of idling a tick.
			for {
				handled, err := worker.RunOnce(ctx)
				if err != nil {
					if ctx.Err() == nil {
						logger.Error("poll failed", "error", err.Error())
					}
					break
				}
				lastPoll.Store(time.Now().UnixNano())
				if handled < worker.Batch || ctx.Err() != nil {
					break
				}
			}
		case <-cleanup.C:
			if err := store.Cleanup(ctx); err != nil && ctx.Err() == nil {
				logger.Error("cleanup failed", "error", err.Error())
			}
		}
	}
}
