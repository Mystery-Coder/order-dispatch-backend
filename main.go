package main

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

//go:embed migrations/*.sql openapi.yaml docs/*
var assets embed.FS

type app struct {
	db                    *pgxpool.Pool
	jwtKey, webhookKey    []byte
	eval, batching, surge bool
	radius                float64
	modelKey, model       string
	demo                  bool
	demoOrigin            string
}

func main() {
	_ = godotenv.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func run(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "migrate" {
		return migrate(ctx, os.Getenv("DATABASE_URL_DIRECT"))
	}
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return err
	}
	cfg.MaxConns = 16
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	ping, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = db.Ping(ping)
	cancel()
	if err != nil {
		return err
	}

	radius, err := strconv.ParseFloat(env("DISPATCH_RADIUS_METERS", "5000"), 64)
	if err != nil || !(radius >= 100 && radius <= 50000) {
		return errors.New("DISPATCH_RADIUS_METERS must be between 100 and 50000")
	}
	a := &app{db: db, jwtKey: []byte(os.Getenv("JWT_SECRET")), webhookKey: []byte(os.Getenv("PAYMENT_WEBHOOK_SECRET")),
		eval: env("EVAL_ENABLED", "false") == "true", radius: radius, batching: os.Getenv("BATCHING_ENABLED") == "true",
		surge: os.Getenv("SURGE_ENABLED") == "true", modelKey: os.Getenv("OPENROUTER_API_KEY"), model: env("OPENROUTER_MODEL", "openai/gpt-4.1-mini")}
	a.demo = os.Getenv("DEMO_ENABLED") == "true"
	a.demoOrigin = os.Getenv("DEMO_ORIGIN")
	if len(a.jwtKey) < 32 {
		return errors.New("JWT_SECRET must be at least 32 bytes")
	}
	if len(args) > 0 {
		return a.provision(ctx, args)
	}
	if len(a.webhookKey) == 0 {
		return errors.New("PAYMENT_WEBHOOK_SECRET is required")
	}

	workerCtx, stopWorkers := context.WithCancel(ctx)
	defer stopWorkers()
	for range 4 {
		go a.dispatch(workerCtx)
	}
	go a.cleanLimits(workerCtx)
	server := &http.Server{Addr: ":" + env("PORT", "8080"), Handler: a.routes(), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 15 * time.Second, IdleTimeout: 75 * time.Second, BaseContext: func(_ net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	log.Printf("listening on %s", server.Addr)
	select {
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	case err := <-done:
		return err
	}
}

func migrate(ctx context.Context, url string) error {
	return migrateInSchema(ctx, url, "")
}

func migrateInSchema(ctx context.Context, url, schema string) error {
	if url == "" {
		return errors.New("DATABASE_URL_DIRECT is required")
	}
	db, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if schema != "" {
		if _, err := tx.Exec(ctx, `SET LOCAL search_path TO `+pgx.Identifier{schema}.Sanitize()+`,public`); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(751904125)`); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations(name text PRIMARY KEY)`); err != nil {
		return err
	}
	files, err := assets.ReadDir("migrations")
	if err != nil {
		return err
	}
	for _, file := range files {
		var applied bool
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name=$1)`, file.Name()).Scan(&applied)
		if err != nil {
			return err
		}
		if applied {
			continue
		}
		sql, err := assets.ReadFile("migrations/" + file.Name())
		if err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("%s: %w", file.Name(), err)
		}
		if _, err = tx.Exec(ctx, `INSERT INTO schema_migrations VALUES($1)`, file.Name()); err != nil {
			return err
		}
		log.Printf("applied %s", file.Name())
	}
	return tx.Commit(ctx)
}
