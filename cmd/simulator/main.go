package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/joho/godotenv"
)

type actor struct {
	ID, Token string
	Capacity  int
}
type order struct {
	ID, Status string
	Total      int64
}
type offer struct {
	ID    string `json:"offer_id"`
	Order string `json:"order_id"`
}
type simulator struct {
	base, secret string
	client       *http.Client
	mu           sync.Mutex
	orders       map[string]*sample
	sse          int
	maxLoad      int
}
type sample struct {
	ready, offered, accepted time.Time
	rider                    string
	duplicate, delivered     bool
}

func main() {
	_ = godotenv.Load()
	base := flag.String("url", "http://localhost:8080", "base URL")
	riders := flag.Int("riders", 100, "number of riders")
	orders := flag.Int("orders", 200, "number of orders")
	window := flag.Duration("window", 80*time.Second, "time over which to submit orders")
	evaluation := flag.Bool("evaluation", false, "300 orders in two minutes with 100 riders")
	flag.Parse()
	if *evaluation {
		*orders, *riders, *window = 300, 100, 2*time.Minute
	}
	if *riders < 1 || *orders < 1 || *window <= 0 {
		log.Fatal("positive order and rider counts and window required")
	}
	s := &simulator{base: strings.TrimRight(*base, "/"), secret: os.Getenv("PAYMENT_WEBHOOK_SECRET"),
		client: &http.Client{Timeout: 10 * time.Second}, orders: make(map[string]*sample)}
	if s.secret == "" {
		log.Fatal("PAYMENT_WEBHOOK_SECRET is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), *window+90*time.Second)
	defer cancel()
	if err := s.run(ctx, *riders, *orders, *window); err != nil {
		log.Fatal(err)
	}
}

func (s *simulator) request(ctx context.Context, method, path, token string, input, output any, headers map[string]string) error {
	var body []byte
	if input != nil {
		body, _ = json.Marshal(input)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if path == "/api/payments/webhook" {
		ts := fmt.Sprint(time.Now().Unix())
		mac := hmac.New(sha256.New, []byte(s.secret))
		mac.Write([]byte(ts + "."))
		mac.Write(body)
		req.Header.Set("X-Signature", fmt.Sprintf("t=%s,v1=%x", ts, mac.Sum(nil)))
	}
	res, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		var problem json.RawMessage
		_ = json.NewDecoder(res.Body).Decode(&problem)
		return fmt.Errorf("%s %s: %d %s", method, path, res.StatusCode, problem)
	}
	if output != nil {
		return json.NewDecoder(res.Body).Decode(output)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	return nil
}

func (s *simulator) run(ctx context.Context, riderCount, orderCount int, window time.Duration) error {
	var fixture struct{ Riders, Restaurants, Customers []actor }
	err := s.request(ctx, "POST", "/api/eval/actors", "", map[string]any{
		"riders": riderCount, "restaurants": 5, "customers": 10, "near": map[string]float64{"lat": 12.97, "lng": 77.59}, "rider_capacity": 2,
	}, &fixture, nil)
	if err != nil {
		return err
	}
	if len(fixture.Riders) != riderCount || len(fixture.Restaurants) != 5 || len(fixture.Customers) != 10 {
		return fmt.Errorf("incorrect eval fixture count")
	}
	riderCtx, stopRiders := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { stopRiders(); workers.Wait() }()
	for i, r := range fixture.Riders {
		workers.Add(1)
		go func() { defer workers.Done(); s.move(riderCtx, r, i) }()
	}
	start := time.Now()
	submitCtx, stopSubmitting := context.WithCancel(ctx)
	submissions := make(chan error, orderCount)
	slots := make(chan struct{}, 32)
	var submitters sync.WaitGroup
	defer func() { stopSubmitting(); submitters.Wait() }()
	for i := range orderCount {
		fire := time.NewTimer(time.Until(start.Add(time.Duration(i) * window / time.Duration(orderCount))))
		select {
		case <-submitCtx.Done():
			fire.Stop()
			break
		case <-fire.C:
		}
		if submitCtx.Err() != nil {
			break
		}
		submitters.Add(1)
		go func() {
			defer submitters.Done()
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			case <-submitCtx.Done():
				return
			}
			if err := s.place(submitCtx, fixture.Customers[i%10], fixture.Restaurants[i%5], i); err != nil {
				submissions <- fmt.Errorf("order %d: %w", i, err)
				stopSubmitting()
			}
		}()
	}
	submitters.Wait()
	select {
	case err := <-submissions:
		return err
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Printf("submitted=%d duration=%s target_window=%s\n", orderCount, time.Since(start).Round(time.Millisecond), window)
	wait := time.NewTicker(time.Second)
	defer wait.Stop()
	for {
		s.mu.Lock()
		done := 0
		for _, stats := range s.orders {
			if stats.delivered {
				done++
			}
		}
		s.mu.Unlock()
		if done == orderCount {
			break
		}
		select {
		case <-ctx.Done():
			return s.report()
		case <-wait.C:
		}
	}
	return s.report()
}

func (s *simulator) place(ctx context.Context, customer, restaurant actor, i int) error {
	var o order
	input := map[string]any{"restaurant_id": restaurant.ID, "destination": map[string]float64{
		"lat": 12.972 + float64(i%12)*0.00015, "lng": 77.592,
	}, "items": []map[string]any{{"sku": "pizza", "quantity": 1}}}
	if err := s.request(ctx, "POST", "/api/orders", customer.Token, input, &o, map[string]string{"Idempotency-Key": fmt.Sprintf("sim-%d", i)}); err != nil {
		return err
	}
	if err := s.request(ctx, "POST", "/api/payments/webhook", "", map[string]any{
		"id": "sim-" + o.ID, "type": "payment.succeeded", "data": map[string]any{"order_id": o.ID, "amount": o.Total},
	}, nil, nil); err != nil {
		return err
	}
	path := "/api/orders/" + o.ID + "/status"
	if err := s.request(ctx, "POST", path, restaurant.Token, map[string]string{"status": "ACCEPTED"}, nil, nil); err != nil {
		return err
	}
	s.mu.Lock()
	s.orders[o.ID] = &sample{ready: time.Now()}
	s.mu.Unlock()
	if err := s.request(ctx, "POST", path, restaurant.Token, map[string]string{"status": "READY"}, nil, nil); err != nil {
		return err
	}
	if i%40 == 0 {
		go s.watch(ctx, customer.Token, o.ID)
	}
	return nil
}

type trip struct {
	orderID string
	due     time.Time
}

func (s *simulator) move(ctx context.Context, r actor, index int) {
	stagger := time.NewTimer(time.Duration(index%100) * 19 * time.Millisecond)
	defer stagger.Stop()
	select {
	case <-ctx.Done():
		return
	case <-stagger.C:
	}
	pings := time.NewTicker(5 * time.Second)
	poll := time.NewTicker(2 * time.Second)
	defer pings.Stop()
	defer poll.Stop()
	tasks := map[string]trip{}
	step := 0
	path := "/api/riders/" + r.ID
	for {
		select {
		case <-ctx.Done():
			return
		case <-pings.C:
			step++
			_ = s.request(ctx, "POST", path+"/location", r.Token, map[string]float64{
				"lat": 12.97 + float64((index+step)%21)*0.00015, "lng": 77.59 + float64(step%10)*0.00017,
			}, nil, nil)
		case <-poll.C:
			for id, t := range tasks {
				if time.Now().Before(t.due) {
					continue
				}
				if err := s.request(ctx, "POST", "/api/orders/"+id+"/status", r.Token, map[string]string{"status": "DELIVERED"}, nil, nil); err != nil {
					continue
				}
				delete(tasks, id)
				s.mu.Lock()
				s.orders[id].delivered = true
				s.mu.Unlock()
			}
			var list struct{ Offers []offer }
			if s.request(ctx, "GET", path+"/offers", r.Token, nil, &list, nil) != nil {
				continue
			}
			for _, f := range list.Offers {
				s.mu.Lock()
				stats := s.orders[f.Order]
				if stats != nil && stats.offered.IsZero() {
					stats.offered = time.Now()
				}
				s.mu.Unlock()
				if stats == nil || index%20 == 19 {
					continue
				} // Deliberately let some riders' offers expire.
				if s.request(ctx, "POST", path+"/offers/"+f.ID+"/accept", r.Token, nil, nil, nil) != nil {
					continue
				}
				s.mu.Lock()
				if stats.rider != "" && stats.rider != r.ID {
					stats.duplicate = true
				}
				stats.rider = r.ID
				stats.accepted = time.Now()
				s.mu.Unlock()
				if err := s.request(ctx, "POST", "/api/orders/"+f.Order+"/status", r.Token, map[string]string{"status": "PICKED_UP"}, nil, nil); err != nil {
					log.Printf("pickup %s: %v", f.Order, err)
					continue
				}
				tasks[f.Order] = trip{f.Order, time.Now().Add(6 * time.Second)}
				s.mu.Lock()
				s.maxLoad = max(s.maxLoad, len(tasks))
				s.mu.Unlock()
			}
		}
	}
}

func (s *simulator) watch(ctx context.Context, token, id string) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", s.base+"/api/orders/"+id+"/track", nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return
	}
	scan := bufio.NewScanner(res.Body)
	for scan.Scan() {
		if strings.HasPrefix(scan.Text(), "event: ") {
			s.mu.Lock()
			s.sse++
			s.mu.Unlock()
		}
	}
}

func p95(values []time.Duration) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return values[(95*len(values)+99)/100-1].Round(time.Millisecond)
}

func (s *simulator) report() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	offerTimes, acceptTimes := []time.Duration{}, []time.Duration{}
	duplicates, delivered := 0, 0
	for _, v := range s.orders {
		if !v.offered.IsZero() {
			offerTimes = append(offerTimes, v.offered.Sub(v.ready))
		}
		if !v.accepted.IsZero() {
			acceptTimes = append(acceptTimes, v.accepted.Sub(v.ready))
		}
		if v.delivered {
			delivered++
		}
		if v.duplicate {
			duplicates++
		}
	}
	fmt.Printf("orders=%d delivered=%d backlog=%d duplicates=%d max_rider_load=%d offer_p95=%s accept_p95=%s sse_events=%d\n",
		len(s.orders), delivered, len(s.orders)-delivered, duplicates, s.maxLoad, p95(offerTimes), p95(acceptTimes), s.sse)
	if duplicates > 0 || delivered != len(s.orders) || s.maxLoad > 2 {
		return fmt.Errorf("simulation did not satisfy delivery and assignment checks")
	}
	return nil
}
