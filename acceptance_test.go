package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/joho/godotenv"
)

func TestOpenRouterTool(t *testing.T) {
	if os.Getenv("TEST_OPENROUTER") != "true" {
		t.Skip("set TEST_OPENROUTER=true to call the configured model")
	}
	file, _ := godotenv.Read()
	a := &app{modelKey: env("OPENROUTER_API_KEY", file["OPENROUTER_API_KEY"]),
		model: env("OPENROUTER_MODEL", file["OPENROUTER_MODEL"])}
	if a.modelKey == "" || a.model == "" {
		t.Fatal("OpenRouter key and model are required")
	}
	args, err := a.requestSupportTool(context.Background(), "Why is it late?")
	if err != nil || args.Intent != "late" {
		t.Fatalf("OpenRouter intent = %q: %v", args.Intent, err)
	}
}

func readyFixture(t *testing.T, a *app, customer, restaurant actor, key string, lat, lng float64) string {
	t.Helper()
	var id string
	err := a.db.QueryRow(context.Background(), `WITH created AS (
		INSERT INTO orders(customer_id,restaurant_id,destination,total,idem_key,fingerprint,status,paid)
		VALUES($1,$2,ST_MakePoint($3,$4)::geography,100,$5,''::bytea,'READY',true) RETURNING id
	) INSERT INTO dispatch_jobs(order_id) SELECT id FROM created RETURNING order_id::text`, customer.ID, restaurant.ID, lng, lat, key).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func actorsAt(t *testing.T, a *app, role string, n, capacity int, lat, lng float64) []actor {
	t.Helper()
	result, err := a.createActors(context.Background(), role, n, capacity, point{&lat, &lng})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func offeredTo(t *testing.T, a *app, id, rider string) string {
	t.Helper()
	var f, to string
	err := a.db.QueryRow(context.Background(), `SELECT id::text,rider_id::text FROM offers WHERE order_id=$1 AND state='OPEN'`, id).Scan(&f, &to)
	if err != nil || to != rider {
		t.Fatalf("offer %s for %s, want %s: %v", f, to, rider, err)
	}
	return f
}

func TestTrackingAndNextOffer(t *testing.T) {
	a := testApp(t)
	ctx := context.Background()
	restaurant := actorsAt(t, a, "restaurant", 1, 1, 12.97, 77.59)[0]
	customers := actorsAt(t, a, "customer", 2, 1, 0, 0)
	offline := actorsAt(t, a, "rider", 1, 1, 12.97, 77.59)[0]
	nearest := actorsAt(t, a, "rider", 1, 1, 12.9701, 77.59)[0]
	next := actorsAt(t, a, "rider", 1, 1, 12.971, 77.59)[0]
	if _, err := a.db.Exec(ctx, `UPDATE locations SET seen_at=clock_timestamp()-interval '60 seconds' WHERE rider_id=$1`, offline.ID); err != nil {
		t.Fatal(err)
	}
	id := readyFixture(t, a, customers[0], restaurant, "tracking", 12.973, 77.595)
	// Pretend a worker died while holding a lease; another worker can reclaim it.
	if _, err := a.db.Exec(ctx, `UPDATE dispatch_jobs SET lease_until=clock_timestamp()-interval '1 second',
		lease_id=gen_random_uuid() WHERE order_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	j, err := a.claim(ctx)
	if err != nil || j.orderID != id {
		t.Fatalf("job reclaim: %+v %v", j, err)
	}
	if err := a.processJob(ctx, j); err != nil {
		t.Fatal(err)
	}
	from := offeredTo(t, a, id, nearest.ID)
	if _, err := a.db.Exec(ctx, `UPDATE offers SET expires_at=clock_timestamp() WHERE id=$1`, from); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := a.processJob(ctx, leaseOrder(t, a, id)); err != nil {
			t.Fatal(err)
		}
	}
	f := offeredTo(t, a, id, next.ID)
	if _, err := a.acceptOffer(ctx, next.ID, f); err != nil {
		t.Fatal(err)
	}
	h := a.routes()
	server := httptest.NewServer(h)
	defer server.Close()
	streamCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	get := func(token, path string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(streamCtx, "GET", server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	path := "/api/orders/" + id + "/track"
	for _, attempt := range []struct {
		token  string
		status int
	}{{"", 401}, {customers[1].Token, 403}} {
		res := get(attempt.token, path)
		res.Body.Close()
		if res.StatusCode != attempt.status {
			t.Fatalf("tracking unauthorized: %d", res.StatusCode)
		}
	}
	res := get(customers[0].Token, path)
	defer res.Body.Close()
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("tracking: %d", res.StatusCode)
	}
	scan := bufio.NewScanner(res.Body)
	read := func(kind string) tracking {
		t.Helper()
		var matched bool
		for scan.Scan() {
			line := scan.Text()
			if strings.HasPrefix(line, "event: ") {
				matched = line == "event: "+kind
			}
			if payload, ok := strings.CutPrefix(line, "data: "); matched && ok {
				var event tracking
				if err := json.Unmarshal([]byte(payload), &event); err != nil {
					t.Fatal(err)
				}
				return event
			}
		}
		t.Fatalf("waiting for %s: %v", kind, scan.Err())
		return tracking{}
	}
	before := read("snapshot")
	if before.Location == nil || before.ETA == nil || before.Order.Status != "READY" {
		t.Fatalf("bad snapshot: %+v", before)
	}
	loc := "/api/riders/" + next.ID + "/location"
	assertCode(t, post(t, h, loc, nearest.Token, map[string]float64{"lat": 12.972, "lng": 77.594}, nil), 403)
	assertCode(t, post(t, h, loc, next.Token, map[string]float64{"lat": 12.972, "lng": 77.594}, nil), 204)
	after := read("tracking")
	if after.Location == nil || after.Location.Lat != 12.972 || after.ETA == nil || *after.ETA == *before.ETA {
		t.Fatalf("bad movement update: %+v", after)
	}
	if _, err := a.db.Exec(ctx, `UPDATE locations SET seen_at=clock_timestamp()-interval '61 seconds' WHERE rider_id=$1`, next.ID); err != nil {
		t.Fatal(err)
	}
	stale := read("tracking")
	if !stale.Stale || stale.ETA != nil {
		t.Fatalf("stale rider has ETA: %+v", stale)
	}
	d, err := a.classify(ctx, stale)
	if err != nil || d.Code != "rider_location_stale" {
		t.Fatalf("wrong delay: %+v %v", d, err)
	}
	assertCode(t, post(t, h, "/api/orders/"+id+"/status", next.Token, map[string]string{"status": "PICKED_UP"}, nil), 200)
	req, err := http.NewRequestWithContext(streamCtx, "GET", server.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+customers[0].Token)
	req.Header.Set("Last-Event-ID", fmt.Sprint(before.Order.Revision))
	reconnected, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer reconnected.Body.Close()
	scan = bufio.NewScanner(reconnected.Body)
	for scan.Scan() {
		if scan.Text() == "event: status" && scan.Scan() && strings.Contains(scan.Text(), `"status":"PICKED_UP"`) {
			return
		}
	}
	t.Fatalf("reconnect missed pickup status: %v", scan.Err())
}

func TestCancellationDuringDispatch(t *testing.T) {
	a := testApp(t)
	ctx := context.Background()
	restaurant := actorsAt(t, a, "restaurant", 1, 1, 14, 78)[0]
	customer := actorsAt(t, a, "customer", 1, 1, 0, 0)[0]
	rider := actorsAt(t, a, "rider", 1, 1, 14, 78)[0]
	id := readyFixture(t, a, customer, restaurant, "cancel", 14, 78)
	j := leaseOrder(t, a, id)
	result := make(chan error, 1)
	go func() { result <- a.processJob(ctx, j) }()
	assertCode(t, post(t, a.routes(), "/api/orders/"+id+"/status", restaurant.Token, map[string]string{"status": "CANCELLED"}, nil), 200)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	var cleared bool
	err := a.db.QueryRow(ctx, `SELECT o.status='CANCELLED' AND r.reserved=0 AND r.active=0
		AND NOT EXISTS(SELECT 1 FROM offers WHERE order_id=o.id AND state='OPEN')
		AND NOT EXISTS(SELECT 1 FROM dispatch_jobs WHERE order_id=o.id)
		FROM orders o CROSS JOIN riders r WHERE o.id=$1 AND r.id=$2`, id, rider.ID).Scan(&cleared)
	if err != nil || !cleared {
		t.Fatalf("cancellation leaked a job, offer or capacity: %v", err)
	}
}

func TestBonusModes(t *testing.T) {
	a := testApp(t)
	ctx := context.Background()
	a.surge = true
	a.batching = true
	customer := actorsAt(t, a, "customer", 1, 1, 0, 0)[0]
	restaurant := actorsAt(t, a, "restaurant", 1, 1, 12.97, 77.59)[0]
	rider := actorsAt(t, a, "rider", 1, 2, 12.981, 77.59)[0]
	first := readyFixture(t, a, customer, restaurant, "first", 12.9701, 77.594)
	second := readyFixture(t, a, customer, restaurant, "second", 12.9703, 77.594)
	if err := a.processJob(ctx, leaseOrder(t, a, first)); err != nil {
		t.Fatal(err)
	}
	f := offeredTo(t, a, first, rider.ID)
	if _, err := a.acceptOffer(ctx, rider.ID, f); err != nil {
		t.Fatal(err)
	}
	// Move within the normal radius so the second offer requires route feasibility,
	// independent of the surge threshold at the time of the second dispatch.
	h := a.routes()
	assertCode(t, post(t, h, "/api/riders/"+rider.ID+"/location", rider.Token, map[string]float64{"lat": 12.97, "lng": 77.59}, nil), 204)
	// An order in the opposite direction would make the nearby delivery detour too far.
	far := readyFixture(t, a, customer, restaurant, "far", 12.97, 77.603)
	if _, err := a.db.Exec(ctx, `UPDATE orders SET destination=ST_MakePoint(77.582,12.97)::geography WHERE id=$1`, first); err != nil {
		t.Fatal(err)
	}
	if err := a.processJob(ctx, leaseOrder(t, a, far)); err != nil {
		t.Fatal(err)
	}
	var offered bool
	if err := a.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM offers WHERE order_id=$1)`, far).Scan(&offered); err != nil || offered {
		t.Fatalf("incompatible offer: %t %v", offered, err)
	}
	if _, err := a.db.Exec(ctx, `UPDATE orders SET destination=ST_MakePoint(77.594,12.9701)::geography WHERE id=$1`, first); err != nil {
		t.Fatal(err)
	}
	if err := a.processJob(ctx, leaseOrder(t, a, second)); err != nil {
		t.Fatal(err)
	}
	f = offeredTo(t, a, second, rider.ID)
	if _, err := a.acceptOffer(ctx, rider.ID, f); err != nil {
		t.Fatal(err)
	}
	var active int
	if err := a.db.QueryRow(ctx, `SELECT active FROM riders WHERE id=$1`, rider.ID).Scan(&active); err != nil || active != 2 {
		t.Fatalf("batched load: %d %v", active, err)
	}
	path := "/api/support/ask"
	body := map[string]string{"question": "where is my order?", "order_id": second}
	assertCode(t, post(t, h, path, customer.Token, body, nil), 200)
	if _, err := a.db.Exec(ctx, `UPDATE rate_buckets SET tokens=0,updated_at=clock_timestamp() WHERE bucket='support' AND subject=$1`, customer.ID); err != nil {
		t.Fatal(err)
	}
	w := post(t, h, path, customer.Token, body, nil)
	assertCode(t, w, 429)
	if w.Header().Get("Retry-After") == "" {
		t.Fatal("missing Retry-After")
	}
}

func TestRoleTransitions(t *testing.T) {
	for _, tc := range []struct {
		role, status, next string
		paid, allowed      bool
	}{
		{"customer", "PLACED", "CANCELLED", false, true},
		{"customer", "ACCEPTED", "CANCELLED", true, false},
		{"restaurant", "PLACED", "READY", true, false},
		{"restaurant", "PLACED", "ACCEPTED", false, false},
		{"restaurant", "PLACED", "ACCEPTED", true, true},
		{"rider", "READY", "DELIVERED", true, false},
		{"rider", "READY", "PICKED_UP", true, true},
		{"admin", "PICKED_UP", "CANCELLED", true, false},
	} {
		t.Run(fmt.Sprintf("%s_%s_%s", tc.role, tc.status, tc.next), func(t *testing.T) {
			rider := "rider"
			o := order{Status: tc.status, Paid: tc.paid, Customer: "customer", Restaurant: "restaurant", Rider: &rider}
			if err := transition(o, identity{id: tc.role, role: tc.role}, tc.next); (err == nil) != tc.allowed {
				t.Fatalf("transition: %v", err)
			}
		})
	}
}
