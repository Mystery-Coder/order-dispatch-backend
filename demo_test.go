package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
)

func TestDemoIsolationAndPayment(t *testing.T) {
	a := testApp(t)
	a.demo = true
	a.demoOrigin = "https://example.github.io"
	routes := a.routes()
	preflight := httptest.NewRequest("OPTIONS", "/api/orders", nil)
	preflight.Header.Set("Origin", a.demoOrigin)
	w := httptest.NewRecorder()
	routes.ServeHTTP(w, preflight)
	if w.Code != 204 || w.Header().Get("Access-Control-Allow-Origin") != a.demoOrigin {
		t.Fatalf("demo origin preflight failed: %d", w.Code)
	}
	w = httptest.NewRecorder()
	routes.ServeHTTP(w, httptest.NewRequest("GET", "/demo/", nil))
	assertCode(t, w, 200)
	fixture := post(t, routes, "/api/demo/actors", "", nil, nil)
	assertCode(t, fixture, 201)
	var actors map[string]actor
	if err := json.Unmarshal(fixture.Body.Bytes(), &actors); err != nil {
		t.Fatal(err)
	}
	normalRider := actorsAt(t, a, "rider", 1, 2, 12.9703, 77.592)[0]
	normalCustomer := actorsAt(t, a, "customer", 1, 1, 0, 0)[0]
	body := map[string]any{"restaurant_id": actors["restaurant"].ID,
		"destination": map[string]float64{"lat": 12.9749, "lng": 77.597},
		"items":       []lineItem{{SKU: "pizza", Quantity: 1}}}
	headers := map[string]string{"Idempotency-Key": "demo"}
	assertCode(t, post(t, routes, "/api/orders", normalCustomer.Token, body, headers), 400)
	result := post(t, routes, "/api/orders", actors["customer"].Token, body, headers)
	assertCode(t, result, 201)
	var order order
	if err := json.Unmarshal(result.Body.Bytes(), &order); err != nil {
		t.Fatal(err)
	}
	payment := "/api/demo/orders/" + order.ID + "/pay"
	assertCode(t, post(t, routes, payment, normalCustomer.Token, nil, nil), 403)
	assertCode(t, post(t, routes, payment, actors["customer"].Token, nil, nil), 204)
	assertCode(t, post(t, routes, payment, actors["customer"].Token, nil, nil), 204)
	path := "/api/orders/" + order.ID + "/status"
	for _, status := range []string{"ACCEPTED", "READY"} {
		assertCode(t, post(t, routes, path, actors["restaurant"].Token, map[string]string{"status": status}, nil), 200)
	}
	if err := a.processJob(context.Background(), leaseOrder(t, a, order.ID)); err != nil {
		t.Fatal(err)
	}
	offerID := offeredTo(t, a, order.ID, actors["rider"].ID)
	assertCode(t, post(t, routes, "/api/riders/"+normalRider.ID+"/offers/"+offerID+"/accept", normalRider.Token, nil, nil), 404)
	assertCode(t, post(t, routes, "/api/riders/"+actors["rider"].ID+"/offers/"+offerID+"/accept", actors["rider"].Token, nil, nil), 200)
}
