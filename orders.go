package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const orderFields = `id::text,customer_id::text,restaurant_id::text,rider_id::text,status,total,paid,revision,created_at,updated_at`

type order struct {
	ID         string    `json:"id"`
	Customer   string    `json:"customer_id"`
	Restaurant string    `json:"restaurant_id"`
	Rider      *string   `json:"rider_id"`
	Status     string    `json:"status"`
	Total      int64     `json:"total"`
	Paid       bool      `json:"paid"`
	Revision   int64     `json:"revision"`
	Created    time.Time `json:"created_at"`
	Updated    time.Time `json:"updated_at"`
}

func scanOrder(row pgx.Row) (order, error) {
	var o order
	err := row.Scan(&o.ID, &o.Customer, &o.Restaurant, &o.Rider, &o.Status, &o.Total, &o.Paid, &o.Revision, &o.Created, &o.Updated)
	return o, err
}

func (o order) visible(who identity) bool {
	return who.role == "admin" || who.role == "customer" && who.id == o.Customer ||
		who.role == "restaurant" && who.id == o.Restaurant || who.role == "rider" && o.Rider != nil && who.id == *o.Rider
}

func lockedOrder(ctx context.Context, tx pgx.Tx, id string) (order, error) {
	return scanOrder(tx.QueryRow(ctx, `SELECT `+orderFields+` FROM orders WHERE id=$1 FOR UPDATE`, id))
}

var menu = map[string]int64{"pizza": 899, "burger": 599, "salad": 499, "fries": 299}

type lineItem struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

func (a *app) createOrder(w http.ResponseWriter, r *http.Request, who identity) error {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" || len(key) > 128 {
		return invalid("Idempotency-Key must be 1–128 characters")
	}
	var input struct {
		Restaurant  string     `json:"restaurant_id"`
		Destination point      `json:"destination"`
		Items       []lineItem `json:"items"`
	}
	if err := decode(w, r, &input); err != nil {
		return err
	}
	if !validID(input.Restaurant) || !input.Destination.valid() || len(input.Items) == 0 || len(input.Items) > 40 {
		return invalid("restaurant_id, destination coordinates, and 1–40 items are required")
	}
	var total int64
	quantities := map[string]int{}
	for _, item := range input.Items {
		price, ok := menu[item.SKU]
		if !ok || item.Quantity < 1 || item.Quantity > 100 {
			return invalid("Each item needs a known sku and quantity 1–100")
		}
		quantities[item.SKU] += item.Quantity
		total += int64(item.Quantity) * price
	}
	normalized, err := json.Marshal(struct {
		Restaurant  string
		Destination point
		Items       map[string]int
	}{
		strings.ToLower(input.Restaurant), input.Destination, quantities,
	})
	if err != nil {
		return err
	}
	fingerprint := sha256.Sum256(normalized)
	ctx := r.Context()
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	o, err := scanOrder(tx.QueryRow(ctx, `INSERT INTO orders(customer_id,restaurant_id,destination,total,idem_key,fingerprint)
		SELECT customer.id,restaurant.id,ST_MakePoint($3,$4)::geography,$5,$6,$7
		FROM actors restaurant JOIN actors customer ON customer.id=$1
		WHERE restaurant.id=$2 AND restaurant.role='restaurant'
		AND restaurant.demo_session IS NOT DISTINCT FROM customer.demo_session
		ON CONFLICT(customer_id,idem_key) DO NOTHING RETURNING `+orderFields,
		who.id, input.Restaurant, input.Destination.Lng, input.Destination.Lat, total, key, fingerprint[:]))
	status := 201
	if errors.Is(err, pgx.ErrNoRows) {
		var same bool
		err = tx.QueryRow(ctx, `SELECT fingerprint=$3 FROM orders WHERE customer_id=$1 AND idem_key=$2`, who.id, key, fingerprint[:]).Scan(&same)
		if errors.Is(err, pgx.ErrNoRows) {
			return invalid("Unknown restaurant")
		}
		if err != nil {
			return err
		}
		if !same {
			return conflict("idempotency_conflict", "Key was already used with a different order")
		}
		o, err = scanOrder(tx.QueryRow(ctx, `SELECT `+orderFields+` FROM orders WHERE customer_id=$1 AND idem_key=$2`, who.id, key))
		status = 200
	}
	if err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	respond(w, status, o)
	return nil
}

func (a *app) getOrder(w http.ResponseWriter, r *http.Request, who identity) error {
	id := r.PathValue("id")
	if !validID(id) {
		return invalid("Invalid order ID")
	}
	o, err := scanOrder(a.db.QueryRow(r.Context(), `SELECT `+orderFields+` FROM orders WHERE id=$1`, id))
	if err != nil {
		return err
	}
	if !o.visible(who) {
		return forbidden()
	}
	respond(w, 200, o)
	return nil
}

func transition(o order, who identity, next string) error {
	if !o.visible(who) {
		return forbidden()
	}
	if next == "CANCELLED" {
		if who.role == "rider" {
			return forbidden()
		}
		if o.Status == "PLACED" || who.role != "customer" && (o.Status == "ACCEPTED" || o.Status == "READY") {
			return nil
		}
		return conflict("illegal_transition", "Order can no longer be cancelled by this actor")
	}
	switch next {
	case "ACCEPTED", "READY":
		if who.role != "restaurant" {
			return forbidden()
		}
		if next == "ACCEPTED" && o.Status == "PLACED" {
			if !o.Paid {
				return conflict("payment_required", "Payment has not succeeded")
			}
			return nil
		}
		if next == "READY" && o.Status == "ACCEPTED" {
			return nil
		}
	case "PICKED_UP", "DELIVERED":
		if who.role != "rider" {
			return forbidden()
		}
		if next == "PICKED_UP" && o.Status == "READY" || next == "DELIVERED" && o.Status == "PICKED_UP" {
			return nil
		}
	default:
		return invalid("Invalid target status")
	}
	return conflict("illegal_transition", "Order cannot move to that status")
}

func (a *app) setStatus(w http.ResponseWriter, r *http.Request, who identity) error {
	id := r.PathValue("id")
	if !validID(id) {
		return invalid("Invalid order ID")
	}
	var input struct {
		Status string `json:"status"`
	}
	if err := decode(w, r, &input); err != nil {
		return err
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
	if err := transition(o, who, input.Status); err != nil {
		return err
	}
	switch input.Status {
	case "READY":
		_, err = tx.Exec(ctx, `INSERT INTO dispatch_jobs(order_id) VALUES($1)`, id)
	case "DELIVERED", "CANCELLED":
		if o.Rider != nil {
			_, err = tx.Exec(ctx, `UPDATE riders SET active=active-1 WHERE id=$1`, *o.Rider)
		} else if input.Status == "CANCELLED" {
			var rider string
			err = tx.QueryRow(ctx, `SELECT rider_id::text FROM offers WHERE order_id=$1 AND state='OPEN'`, id).Scan(&rider)
			if errors.Is(err, pgx.ErrNoRows) {
				err = nil
			} else if err == nil {
				if _, err = tx.Exec(ctx, `UPDATE riders SET reserved=reserved-1 WHERE id=$1`, rider); err != nil {
					return err
				}
				_, err = tx.Exec(ctx, `UPDATE offers SET state='CANCELLED' WHERE order_id=$1 AND state='OPEN'`, id)
			}
		}
		if err != nil {
			return err
		}
		if input.Status == "CANCELLED" {
			if _, err = tx.Exec(ctx, `UPDATE payment_events SET refund_pending=true WHERE order_id=$1`, id); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `DELETE FROM dispatch_jobs WHERE order_id=$1`, id)
		}
	}
	if err != nil {
		return err
	}
	o, err = scanOrder(tx.QueryRow(ctx, `UPDATE orders SET status=$2,revision=revision+1,updated_at=clock_timestamp()
		WHERE id=$1 RETURNING `+orderFields, id, input.Status))
	if err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	respond(w, 200, o)
	return nil
}
