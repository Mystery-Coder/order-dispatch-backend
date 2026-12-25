package main

import (
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"
)

func TestSimulatorProfiles(t *testing.T) {
	if os.Getenv("TEST_SIMULATOR") != "true" {
		t.Skip("set TEST_SIMULATOR=true to run both load profiles")
	}
	for _, profile := range []struct {
		name  string
		count int
		flags []string
	}{
		{name: "default", count: 200},
		{name: "evaluation", count: 300, flags: []string{"-evaluation"}},
	} {
		t.Run(profile.name, func(t *testing.T) {
			a := testApp(t)
			server := httptest.NewServer(a.routes())
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			var workers sync.WaitGroup
			defer func() { cancel(); workers.Wait() }()
			for range 4 {
				workers.Add(1)
				go func() { defer workers.Done(); a.dispatch(ctx) }()
			}
			args := append([]string{"run", "./cmd/simulator", "-url", server.URL}, profile.flags...)
			cmd := exec.CommandContext(ctx, "go", args...)
			cmd.Env = append(os.Environ(), "PAYMENT_WEBHOOK_SECRET="+string(a.webhookKey))
			output, err := cmd.CombinedOutput()
			t.Logf("%s", output)
			if err != nil {
				t.Fatal(err)
			}
			var total, delivered, assignments int
			var createdSpan float64
			err = a.db.QueryRow(ctx, `SELECT count(*),count(*) FILTER (WHERE status='DELIVERED'),
				(SELECT count(*) FROM offers WHERE state='ACCEPTED'),
				extract(epoch FROM max(created_at)-min(created_at))::float8
				FROM orders`).Scan(&total, &delivered, &assignments, &createdSpan)
			if err != nil {
				t.Fatal(err)
			}
			if total != profile.count || delivered != total || assignments != total {
				t.Fatalf("orders=%d delivered=%d accepted_offers=%d", total, delivered, assignments)
			}
			t.Logf("database first-to-last order creation: %.2fs", createdSpan)
			var firstOfferP95 float64
			err = a.db.QueryRow(ctx, `WITH ready AS (
				SELECT order_id,min(created_at) AS ready_at FROM order_events WHERE status='READY' AND rider_id IS NULL GROUP BY order_id
			), first_offer AS (
				SELECT order_id,min(expires_at)-interval '30 seconds' AS offered_at FROM offers GROUP BY order_id
			) SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM first_offer.offered_at-ready.ready_at))
			FROM ready JOIN first_offer USING(order_id)`).Scan(&firstOfferP95)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("database ready-to-first-offer p95: %.2fs", firstOfferP95)
		})
	}
}
