package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	port := getenv("PORT", "8080")
	dbPath := getenv("DB_PATH", "/data/email.db")

	store, err := NewStore(dbPath)
	if err != nil {
		log.Fatalf("store: %v", err)
	}
	defer store.Close()
	if err := store.BackfillAttachments(context.Background()); err != nil {
		log.Printf("WARN: backfill attachments: %v", err)
	}

	host := os.Getenv("IMAP_HOST")
	pass := os.Getenv("IMAP_PASSWORD")
	if host == "" || pass == "" {
		log.Printf("WARN: IMAP_HOST/IMAP_PASSWORD not set — running idle (no sync) until the Secret is populated")
	}

	interval, _ := time.ParseDuration(getenv("SYNC_INTERVAL", "60s"))
	if interval <= 0 {
		interval = time.Minute
	}
	maxFetch := atoui(getenv("MAX_FETCH", "500"))
	if maxFetch == 0 {
		maxFetch = 500
	}

	// Rule engine: declarative rules that trigger Hermes sessions on ingest.
	// Prefer NATS queue (serialized, retryable) when NATS_URL is set; fall back
	// to direct HTTP webhook otherwise.
	var natsConn *nats.Conn
	if natsURL := getenv("NATS_URL", ""); natsURL != "" {
		nc, err := nats.Connect(natsURL,
			nats.Name("email-sync"),
			nats.MaxReconnects(-1),
			nats.ReconnectWait(2*time.Second),
		)
		if err != nil {
			log.Printf("WARN: nats connect failed, falling back to HTTP webhook: %v", err)
		} else {
			natsConn = nc
			log.Printf("nats: connected to %s", natsURL)
		}
	}
	engine := NewRuleEngine(
		getenv("HERMES_WEBHOOK_URL", ""),
		os.Getenv("HERMES_WEBHOOK_TOKEN"),
		getenv("AUTH_TRUSTED_RESOLVER", defaultAuthResolver),
		natsConn,
		getenv("NATS_SUBJECT", "hermes.jobs.email-triage"),
	)
	if err := engine.LoadRules(getenv("RULES_PATH", "/config/rules.yaml")); err != nil {
		log.Printf("WARN: rules not loaded: %v", err)
	}

	syncer := NewSyncer(store, host, getenv("IMAP_PORT", "993"),
		os.Getenv("IMAP_USERNAME"), pass, interval, maxFetch, engine)
	forwarder := NewForwarder()
	srv := &Server{store: store, syncer: syncer, forwarder: forwarder}
	srv.rules = engine

	// Background sync loop.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go syncer.Run(ctx)

	// Cloudflare R2 + Queue drainer (durable inbound path).
	r2 := NewR2Client()
	queue := NewQueueClient()
	if r2 != nil || queue != nil {
		log.Printf("drainer: r2=%v queue=%v", r2 != nil, queue != nil)
		drainer := NewDrainer(store, engine, forwarder, r2, queue)
		go drainer.Run(ctx)
	}

	s := &http.Server{
		Addr:              ":" + port,
		Handler:           srv.routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("email-sync listening on :%s (db=%s)", port, dbPath)
	if err := s.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server: %v", err)
	}
}
