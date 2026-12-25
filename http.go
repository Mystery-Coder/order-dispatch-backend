package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type problem struct {
	status        int
	code, message string
}

func (e problem) Error() string           { return e.message }
func invalid(message string) error        { return problem{400, "invalid_input", message} }
func conflict(code, message string) error { return problem{409, code, message} }
func forbidden() error                    { return problem{403, "forbidden", "You don't have access to this resource"} }
func notFound() error                     { return problem{404, "not_found", "Resource not found"} }
func limited() error                      { return problem{429, "rate_limited", "Try again shortly"} }

func respond(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

type identity struct {
	id, role string
	demo     bool
}

type claims struct {
	Role string `json:"role"`
	Demo bool   `json:"demo,omitempty"`
	jwt.RegisteredClaims
}

func (a *app) issueToken(id, role string, demo bool, ttl time.Duration) (string, error) {
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims{
		Role: role, Demo: demo, RegisteredClaims: jwt.RegisteredClaims{
			Issuer: "tomato-live", Subject: id, ExpiresAt: jwt.NewNumericDate(time.Now().Add(ttl)),
		},
	}).SignedString(a.jwtKey)
}

type endpoint func(http.ResponseWriter, *http.Request, identity) error

func (a *app) wrap(role, bucket string, handler endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var who identity
		var err error
		if role != "" {
			who, err = a.authenticate(r)
			if err == nil && role != "*" && role != who.role {
				err = forbidden()
			}
		}
		if err == nil && bucket != "" {
			subject := who.id
			if subject == "" {
				subject, _, _ = net.SplitHostPort(r.RemoteAddr)
			}
			err = a.allow(r.Context(), bucket, subject)
		}
		if err == nil {
			err = handler(w, r, who)
		}
		if err == nil {
			return
		}
		if r.Context().Err() != nil {
			return
		}
		var p problem
		if errors.Is(err, pgx.ErrNoRows) {
			err = notFound()
		}
		if !errors.As(err, &p) {
			log.Printf("%s %s: %v", r.Method, r.URL.Path, err)
			p = problem{500, "internal_error", "Request failed"}
		}
		if p.status == 429 {
			w.Header().Set("Retry-After", "5")
		}
		respond(w, p.status, map[string]any{"error": map[string]string{"code": p.code, "message": p.message}})
	}
}

func (a *app) authenticate(r *http.Request) (identity, error) {
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if ok {
		c := &claims{}
		token, err := jwt.ParseWithClaims(raw, c, func(*jwt.Token) (any, error) { return a.jwtKey, nil },
			jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer("tomato-live"), jwt.WithExpirationRequired())
		if err == nil && token.Valid && validID(c.Subject) {
			return identity{id: c.Subject, role: c.Role, demo: c.Demo}, nil
		}
	}
	return identity{}, problem{401, "unauthorized", "A valid bearer token is required"}
}

func (a *app) routes() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /api/orders", a.wrap("customer", "orders", a.createOrder))
	m.HandleFunc("GET /api/orders/{id}", a.wrap("*", "", a.getOrder))
	m.HandleFunc("POST /api/orders/{id}/status", a.wrap("*", "", a.setStatus))
	m.HandleFunc("GET /api/orders/{id}/track", a.wrap("customer", "track", a.track))
	m.HandleFunc("POST /api/riders/{id}/location", a.wrap("rider", "location", a.location))
	m.HandleFunc("GET /api/riders/{id}/offers", a.wrap("rider", "", a.listOffers))
	m.HandleFunc("POST /api/riders/{id}/offers/{offerId}/accept", a.wrap("rider", "", a.accept))
	m.HandleFunc("POST /api/payments/webhook", a.wrap("", "", a.payment))
	m.HandleFunc("POST /api/support/ask", a.wrap("customer", "support", a.support))
	m.HandleFunc("GET /api/ops/orders/{id}/delay", a.wrap("admin", "", a.delay))
	if a.eval {
		m.HandleFunc("POST /api/eval/actors", a.wrap("", "eval", a.evalActors))
	}
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		var migrated bool
		err := a.db.QueryRow(ctx, `SELECT to_regclass('dispatch_jobs') IS NOT NULL`).Scan(&migrated)
		if err != nil || !migrated {
			respond(w, 503, map[string]any{"error": map[string]string{"code": "unavailable", "message": "Database not ready"}})
			return
		}
		respond(w, 200, map[string]string{"status": "ok"})
	})
	m.HandleFunc("GET /docs/openapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
		spec, _ := assets.ReadFile("openapi.yaml")
		w.Header().Set("Content-Type", "application/yaml")
		_, _ = w.Write(spec)
	})
	m.HandleFunc("GET /docs", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<!doctype html><meta charset="utf-8"><title>Tomato Live API</title><link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css"><div id="swagger"></div><script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script><script>SwaggerUIBundle({url:"/docs/openapi.yaml",dom_id:"#swagger"})</script><p><a href="/docs/openapi.yaml">OpenAPI specification</a></p>`)
	})
	m.HandleFunc("/api/", a.wrap("", "", func(http.ResponseWriter, *http.Request, identity) error { return notFound() }))
	return a.demoRoutes(m)
}

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		return nil, invalid("Cannot read request body or body exceeds 64 KiB")
	}
	return body, nil
}

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	body, err := readBody(w, r)
	if err != nil {
		return err
	}
	if json.Unmarshal(body, v) != nil {
		return invalid("Invalid JSON body")
	}
	return nil
}

func validID(id string) bool {
	var uuid pgtype.UUID
	return len(id) == 36 && uuid.Scan(id) == nil && uuid.Valid
}

type point struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

func (p point) valid() bool {
	return p.Lat != nil && p.Lng != nil && *p.Lat >= -90 && *p.Lat <= 90 && *p.Lng >= -180 && *p.Lng <= 180
}

func (a *app) provision(ctx context.Context, args []string) error {
	if len(args) != 2 && len(args) != 4 || args[0] != "actor" {
		return errors.New("usage: tomato actor <admin|customer|restaurant|rider> [<lat> <lng> for restaurant/rider]")
	}
	var p point
	role := args[1]
	switch role {
	case "restaurant", "rider":
		if len(args) != 4 {
			return invalid("latitude and longitude required")
		}
		lat, err1 := strconv.ParseFloat(args[2], 64)
		lng, err2 := strconv.ParseFloat(args[3], 64)
		p = point{&lat, &lng}
		if err1 != nil || err2 != nil || !p.valid() {
			return invalid("invalid coordinates")
		}
	case "admin", "customer":
		if len(args) != 2 {
			return invalid("this role does not take coordinates")
		}
	default:
		return invalid("invalid role")
	}
	id, err := a.createActors(ctx, role, 1, 2, p)
	if err != nil {
		return err
	}
	out, err := json.Marshal(id[0])
	if err == nil {
		fmt.Println(string(out))
	}
	return err
}

type actor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity,omitempty"`
}

func (a *app) seed(ctx context.Context, tx pgx.Tx, role string, count, capacity int, p point) ([]actor, error) {
	result := make([]actor, 0, count)
	rows, err := tx.Query(ctx, `WITH created AS (
		INSERT INTO actors(role,pickup) SELECT $1, CASE WHEN $1='restaurant' THEN ST_MakePoint($2,$3)::geography END
		FROM generate_series(1,$4) RETURNING id
	), new_riders AS (
		INSERT INTO riders(id,capacity) SELECT id,$5 FROM created WHERE $1='rider' RETURNING id
	), new_locations AS (
		INSERT INTO locations SELECT id,ST_MakePoint($2,$3)::geography,clock_timestamp() FROM new_riders
	) SELECT id::text FROM created`, role, p.Lng, p.Lat, count, capacity)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var item actor
		if err := rows.Scan(&item.ID); err != nil {
			return nil, err
		}
		if role == "rider" {
			item.Capacity = capacity
		}
		item.Token, err = a.issueToken(item.ID, role, false, 24*time.Hour)
		if err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (a *app) createActors(ctx context.Context, role string, count, capacity int, p point) ([]actor, error) {
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	result, err := a.seed(ctx, tx, role, count, capacity, p)
	if err != nil {
		return nil, err
	}
	return result, tx.Commit(ctx)
}

func (a *app) evalActors(w http.ResponseWriter, r *http.Request, _ identity) error {
	var input struct {
		Riders      int   `json:"riders"`
		Restaurants int   `json:"restaurants"`
		Customers   int   `json:"customers"`
		Near        point `json:"near"`
		Capacity    int   `json:"rider_capacity"`
	}
	if err := decode(w, r, &input); err != nil {
		return err
	}
	if !input.Near.valid() || input.Capacity < 1 || input.Capacity > 20 {
		return invalid("near and rider_capacity (1–20) are required")
	}
	ctx := r.Context()
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	result := make(map[string][]actor, 3)
	for role, count := range map[string]int{"rider": input.Riders, "restaurant": input.Restaurants, "customer": input.Customers} {
		if count < 0 || count > 1000 {
			return invalid("actor counts must be between 0 and 1000")
		}
		result[role+"s"], err = a.seed(ctx, tx, role, count, input.Capacity, input.Near)
		if err != nil {
			return err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	respond(w, 200, result)
	return nil
}
