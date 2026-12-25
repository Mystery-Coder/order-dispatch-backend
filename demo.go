package main

import (
	"io/fs"
	"net/http"
	"time"
)

func (a *app) demoRoutes(m *http.ServeMux) http.Handler {
	if a.demo {
		site, _ := fs.Sub(assets, "docs")
		m.Handle("GET /demo/", http.StripPrefix("/demo/", http.FileServerFS(site)))
		m.HandleFunc("POST /api/demo/actors", a.wrap("", "demo", a.demoActors))
		m.HandleFunc("POST /api/demo/orders/{id}/pay", a.wrap("customer", "", a.demoPay))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		if origin != "" && origin == a.demoOrigin {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			if r.Method == http.MethodOptions {
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, Last-Event-ID")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		m.ServeHTTP(w, r)
	})
}

func (a *app) demoActors(w http.ResponseWriter, r *http.Request, _ identity) error {
	ctx := r.Context()
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	result := make(map[string]actor, 3)
	var session string
	for _, role := range []string{"restaurant", "rider", "customer"} {
		lat, lng := 12.9703, 77.5920
		if role == "rider" {
			lat, lng = 12.9662, 77.5870
		}
		items, err := a.seed(ctx, tx, role, 1, 1, point{&lat, &lng})
		if err != nil {
			return err
		}
		item := items[0]
		if session == "" {
			session = item.ID
		}
		if _, err = tx.Exec(ctx, `UPDATE actors SET demo_session=$2 WHERE id=$1`, item.ID, session); err != nil {
			return err
		}
		item.Token, err = a.issueToken(item.ID, role, role == "customer", time.Hour)
		if err != nil {
			return err
		}
		result[role] = item
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	respond(w, 201, result)
	return nil
}

func (a *app) demoPay(w http.ResponseWriter, r *http.Request, who identity) error {
	if !who.demo {
		return forbidden()
	}
	id := r.PathValue("id")
	if !validID(id) {
		return invalid("Invalid order ID")
	}
	ctx := r.Context()
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	o, err := lockedOrder(ctx, tx, id)
	if err != nil {
		return err
	}
	if o.Customer != who.id {
		return forbidden()
	}
	if !o.Paid {
		if o.Status != "PLACED" {
			return conflict("not_payable", "Demo order is no longer payable")
		}
		if err = recordPayment(ctx, tx, "demo:"+o.ID, o); err != nil {
			return err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
