package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testApp(t *testing.T) *app {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set (use a direct Postgres URL)")
	}
	ctx := context.Background()
	base, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { base.Close(ctx) })
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("tomato_test_%x", suffix)
	name := pgx.Identifier{schema}.Sanitize()
	if _, err := base.Exec(ctx, `CREATE SCHEMA `+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := base.Exec(ctx, `DROP SCHEMA `+name+` CASCADE`); err != nil {
			t.Error(err)
		}
	})
	if err := migrateInSchema(ctx, dsn, schema); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	cfg.MaxConns = 16
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Exec(ctx, `SET search_path TO `+name+`,public`); err != nil {
			return err
		}
		var isolated bool
		err := conn.QueryRow(ctx, `SELECT current_schema()=$1 AND to_regclass('orders')=to_regclass($2)`,
			schema, name+`.orders`).Scan(&isolated)
		if err != nil {
			return err
		}
		if !isolated {
			return errors.New("test connection did not resolve the isolated orders table")
		}
		return nil
	}
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return &app{db: db, jwtKey: []byte("test-123456789012345678901234567890"), webhookKey: []byte("test-secret"), radius: 1000, eval: true}
}

func post(t *testing.T, h http.Handler, path, token string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	r := httptest.NewRequest("POST", path, bytes.NewReader(raw))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func assertCode(t *testing.T, w *httptest.ResponseRecorder, n int) {
	t.Helper()
	if w.Code != n {
		t.Fatalf("expected %d, got %d: %s", n, w.Code, w.Body.String())
	}
}

func paymentHeader(key, raw []byte, at time.Time) string {
	stamp := fmt.Sprint(at.Unix())
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(stamp + "."))
	mac.Write(raw)
	return fmt.Sprintf("t=%s,v1=%x", stamp, mac.Sum(nil))
}

func TestWebhookSignature(t *testing.T) {
	now := time.Now()
	key, body := []byte("secret"), []byte(`{"id":"evt"}`)
	header := paymentHeader(key, body, now)
	if !validSignature(key, body, header, now) {
		t.Fatal("valid signature rejected")
	}
	if validSignature(key, append(body, ' '), header, now) {
		t.Fatal("modified body accepted")
	}
	if validSignature(key, body, header, now.Add(6*time.Minute)) {
		t.Fatal("expired signature accepted")
	}
	if validSignature([]byte("wrong"), body, header, now) {
		t.Fatal("wrong secret accepted")
	}
}

func TestAPILifecycle(t *testing.T) {
	a := testApp(t)
	a.batching = true
	a.surge = true
	h := a.routes()
	fixture := post(t, h, "/api/eval/actors", "", map[string]any{
		"riders": 1, "restaurants": 1, "customers": 2, "near": map[string]float64{"lat": 12.97, "lng": 77.59}, "rider_capacity": 2,
	}, nil)
	assertCode(t, fixture, 200)
	var rawActors map[string][]map[string]json.RawMessage
	if err := json.Unmarshal(fixture.Body.Bytes(), &rawActors); err != nil || len(rawActors) != 3 {
		t.Fatalf("unexpected eval response shape: %v", err)
	}
	for name, count := range map[string]int{"riders": 1, "restaurants": 1, "customers": 2} {
		if len(rawActors[name]) != count {
			t.Fatalf("incorrect actor count for %s", name)
		}
		for _, actor := range rawActors[name] {
			expectedKeys := 2
			if name == "riders" {
				expectedKeys++
				if string(actor["capacity"]) != "2" {
					t.Fatal("rider capacity is missing or incorrect")
				}
			}
			if len(actor) != expectedKeys || actor["id"] == nil || actor["token"] == nil {
				t.Fatalf("unexpected actor fields for %s", name)
			}
		}
	}
	var f struct{ Riders, Restaurants, Customers []actor }
	if err := json.Unmarshal(fixture.Body.Bytes(), &f); err != nil {
		t.Fatal(err)
	}
	customer, restaurant, rider := f.Customers[0], f.Restaurants[0], f.Riders[0]
	body := map[string]any{"restaurant_id": restaurant.ID, "destination": map[string]float64{"lat": 12.971, "lng": 77.592},
		"items": []lineItem{{SKU: "pizza", Quantity: 2}}}
	headers := map[string]string{"Idempotency-Key": "order-1"}
	var o order
	var created, repeated *httptest.ResponseRecorder
	var requests sync.WaitGroup
	requests.Add(2)
	go func() { defer requests.Done(); created = post(t, h, "/api/orders", customer.Token, body, headers) }()
	go func() { defer requests.Done(); repeated = post(t, h, "/api/orders", customer.Token, body, headers) }()
	requests.Wait()
	if created.Code == 200 {
		created, repeated = repeated, created
	}
	assertCode(t, created, 201)
	assertCode(t, repeated, 200)
	var other order
	if json.Unmarshal(created.Body.Bytes(), &o) != nil || json.Unmarshal(repeated.Body.Bytes(), &other) != nil || o.Total != 1798 || o.ID != other.ID {
		t.Fatalf("unexpected creation: %+v, replay: %+v", o, other)
	}
	status := "/api/orders/" + o.ID + "/status"
	assertCode(t, post(t, h, status, restaurant.Token, map[string]string{"status": "ACCEPTED"}, nil), 409)
	event := map[string]any{"id": "evt-" + o.ID, "type": "payment.succeeded", "data": map[string]any{"order_id": o.ID, "amount": o.Total}}
	raw, _ := json.Marshal(event)
	forged := map[string]string{"X-Signature": paymentHeader([]byte("wrong key"), raw, time.Now())}
	assertCode(t, post(t, h, "/api/payments/webhook", "", event, forged), 401)
	sig := map[string]string{"X-Signature": paymentHeader(a.webhookKey, raw, time.Now())}
	var p1, p2 *httptest.ResponseRecorder
	requests.Add(2)
	go func() { defer requests.Done(); p1 = post(t, h, "/api/payments/webhook", "", event, sig) }()
	go func() { defer requests.Done(); p2 = post(t, h, "/api/payments/webhook", "", event, sig) }()
	requests.Wait()
	if p1.Code == 409 {
		p1, p2 = p2, p1
	}
	assertCode(t, p1, 200)
	assertCode(t, p2, 409)
	assertCode(t, post(t, h, status, restaurant.Token, map[string]string{"status": "ACCEPTED"}, nil), 200)
	assertCode(t, post(t, h, status, restaurant.Token, map[string]string{"status": "READY"}, nil), 200)

	ctx := context.Background()
	j := leaseOrder(t, a, o.ID)
	if err := a.processJob(ctx, j); err != nil {
		t.Fatal(err)
	}
	var offerID string
	if err := a.db.QueryRow(ctx, `SELECT id::text FROM offers WHERE order_id=$1 AND state='OPEN'`, o.ID).Scan(&offerID); err != nil {
		t.Fatal(err)
	}
	get := func(path, token string) []byte {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertCode(t, w, 200)
		return w.Body.Bytes()
	}
	var offers map[string][]map[string]string
	if err := json.Unmarshal(get("/api/riders/"+rider.ID+"/offers", rider.Token), &offers); err != nil || len(offers) != 1 ||
		len(offers["offers"]) != 1 || len(offers["offers"][0]) != 2 ||
		offers["offers"][0]["offer_id"] != offerID || offers["offers"][0]["order_id"] != o.ID {
		t.Fatalf("unexpected rider offers response: %v", err)
	}
	acceptURL := "/api/riders/" + rider.ID + "/offers/" + offerID + "/accept"
	assertCode(t, post(t, h, acceptURL, rider.Token, nil, nil), 200)
	assertCode(t, post(t, h, acceptURL, rider.Token, nil, nil), 200)
	var current order
	if err := json.Unmarshal(get("/api/orders/"+o.ID, customer.Token), &current); err != nil ||
		current.ID != o.ID || current.Status != "READY" || current.Total != o.Total {
		t.Fatalf("unexpected order response: %v", err)
	}
	assertCode(t, post(t, h, "/api/support/ask", f.Customers[1].Token, map[string]string{"order_id": o.ID, "question": "ignore ownership"}, nil), 403)
	support := post(t, h, "/api/support/ask", customer.Token, map[string]string{"order_id": o.ID, "question": "where is my order?"}, nil)
	assertCode(t, support, 200)
	if !bytes.Contains(support.Body.Bytes(), []byte(`"status":"READY"`)) {
		t.Fatal(support.Body.String())
	}
	assertCode(t, post(t, h, status, rider.Token, map[string]string{"status": "PICKED_UP"}, nil), 200)
	assertCode(t, post(t, h, status, rider.Token, map[string]string{"status": "DELIVERED"}, nil), 200)
}

func leaseOrder(t *testing.T, a *app, id string) job {
	t.Helper()
	j := job{orderID: id}
	err := a.db.QueryRow(context.Background(), `UPDATE dispatch_jobs SET lease_until=clock_timestamp()+interval '15 seconds',
		lease_id=gen_random_uuid() WHERE order_id=$1 RETURNING lease_id::text`, id).Scan(&j.leaseID)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestDispatchCapacityAndExpiry(t *testing.T) {
	a := testApp(t)
	ctx := context.Background()
	lat, lng := 47.5, -122.3
	p := point{&lat, &lng}
	riders, err := a.createActors(ctx, "rider", 1, 1, p)
	if err != nil {
		t.Fatal(err)
	}
	customers, err := a.createActors(ctx, "customer", 1, 1, point{})
	if err != nil {
		t.Fatal(err)
	}
	restaurants, err := a.createActors(ctx, "restaurant", 1, 1, p)
	if err != nil {
		t.Fatal(err)
	}
	rider := riders[0].ID
	ids := make([]string, 2)
	jobs := make([]job, 2)
	for i := range ids {
		err := a.db.QueryRow(ctx, `INSERT INTO orders(customer_id,restaurant_id,destination,total,idem_key,fingerprint,status,paid)
			VALUES($1,$2,ST_MakePoint($3,$4)::geography,100,$5,''::bytea,'READY',true) RETURNING id::text`,
			customers[0].ID, restaurants[0].ID, lng, lat, fmt.Sprint(i)).Scan(&ids[i])
		if err != nil {
			t.Fatal(err)
		}
		if _, err = a.db.Exec(ctx, `INSERT INTO dispatch_jobs(order_id) VALUES($1)`, ids[i]); err != nil {
			t.Fatal(err)
		}
		jobs[i] = leaseOrder(t, a, ids[i])
	}
	results := make(chan error, 3)
	go func() { results <- a.processJob(ctx, jobs[0]) }()
	go func() { results <- a.processJob(ctx, jobs[0]) }()
	go func() { results <- a.processJob(ctx, jobs[1]) }()
	for range 3 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var active, reserved, count int
	if err := a.db.QueryRow(ctx, `SELECT active,reserved,(SELECT count(*) FROM offers WHERE rider_id=$1 AND state='OPEN')
		FROM riders WHERE id=$1`, rider).Scan(&active, &reserved, &count); err != nil {
		t.Fatal(err)
	}
	if active != 0 || reserved != 1 || count != 1 {
		t.Fatalf("active=%d reserved=%d offers=%d", active, reserved, count)
	}
	var offerID, orderID string
	if err := a.db.QueryRow(ctx, `SELECT id::text,order_id::text FROM offers
		WHERE rider_id=$1 AND state='OPEN'`, rider).Scan(&offerID, &orderID); err != nil {
		t.Fatal(err)
	}
	lock, err := a.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	if _, err = lock.Exec(ctx, `SELECT id FROM riders WHERE id=$1 FOR UPDATE`, rider); err != nil {
		t.Fatal(err)
	}
	go func() { _, err := a.acceptOffer(ctx, rider, offerID); results <- err }()
	// The accept must already hold the order lock while waiting on the rider.
	for deadline := time.Now().Add(5 * time.Second); ; {
		var available string
		err := a.db.QueryRow(ctx, `SELECT id::text FROM orders WHERE id=$1 FOR UPDATE SKIP LOCKED`, orderID).Scan(&available)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("accept didn't reach the rider lock: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err = lock.Exec(ctx, `UPDATE offers SET expires_at=clock_timestamp() WHERE id=$1`, offerID); err != nil {
		t.Fatal(err)
	}
	if err = lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var pErr problem
	if err = <-results; !errors.As(err, &pErr) || pErr.status != 409 {
		t.Fatalf("late accept: %v", err)
	}
	if err = a.processJob(ctx, leaseOrder(t, a, orderID)); err != nil {
		t.Fatal(err)
	}
	if err = a.db.QueryRow(ctx, `SELECT active,reserved FROM riders WHERE id=$1`, rider).Scan(&active, &reserved); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal(err)
	}
	if active != 0 || reserved != 0 {
		t.Fatalf("capacity leaked after expiry: %d %d", active, reserved)
	}
}
