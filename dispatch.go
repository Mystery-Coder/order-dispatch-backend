package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
)

func (a *app) location(w http.ResponseWriter, r *http.Request, who identity) error {
	if who.id != r.PathValue("id") {
		return forbidden()
	}
	received := time.Now()
	var p point
	if err := decode(w, r, &p); err != nil {
		return err
	}
	if !p.valid() {
		return invalid("lat and lng are required and must be in range")
	}
	_, err := a.db.Exec(r.Context(), `INSERT INTO locations VALUES($1,ST_MakePoint($2,$3)::geography,$4)
		ON CONFLICT(rider_id) DO UPDATE SET point=excluded.point,seen_at=excluded.seen_at
		WHERE locations.seen_at < excluded.seen_at`, who.id, p.Lng, p.Lat, received)
	if err != nil {
		return err
	}
	w.WriteHeader(204)
	return nil
}

type offer struct {
	ID      string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

func (a *app) listOffers(w http.ResponseWriter, r *http.Request, who identity) error {
	if who.id != r.PathValue("id") {
		return forbidden()
	}
	rows, err := a.db.Query(r.Context(), `SELECT f.id::text,f.order_id::text FROM offers f JOIN locations l ON l.rider_id=f.rider_id
		WHERE f.rider_id=$1 AND f.state='OPEN' AND f.expires_at>clock_timestamp()
		AND l.seen_at>clock_timestamp()-interval '60 seconds' ORDER BY f.expires_at`, who.id)
	if err != nil {
		return err
	}
	defer rows.Close()
	items := make([]offer, 0)
	for rows.Next() {
		var f offer
		if err := rows.Scan(&f.ID, &f.OrderID); err != nil {
			return err
		}
		items = append(items, f)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	respond(w, 200, map[string][]offer{"offers": items})
	return nil
}

func (a *app) accept(w http.ResponseWriter, r *http.Request, who identity) error {
	if who.id != r.PathValue("id") {
		return forbidden()
	}
	id := r.PathValue("offerId")
	if !validID(id) {
		return invalid("Invalid offer ID")
	}
	o, err := a.acceptOffer(r.Context(), who.id, id)
	if err != nil {
		return err
	}
	respond(w, 200, o)
	return nil
}

func (a *app) acceptOffer(ctx context.Context, rider, id string) (order, error) {
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return order{}, err
	}
	defer tx.Rollback(ctx)
	var orderID string
	err = tx.QueryRow(ctx, `SELECT order_id::text FROM offers WHERE id=$1 AND rider_id=$2`, id, rider).Scan(&orderID)
	if err != nil {
		return order{}, err
	}
	o, err := lockedOrder(ctx, tx, orderID)
	if err != nil {
		return order{}, err
	}
	var active, reserved int
	err = tx.QueryRow(ctx, `SELECT active,reserved FROM riders WHERE id=$1 FOR UPDATE`, rider).Scan(&active, &reserved)
	if err != nil {
		return order{}, err
	}
	var state string
	var actionable bool
	err = tx.QueryRow(ctx, `SELECT state, expires_at>clock_timestamp() AND EXISTS(
		SELECT 1 FROM locations WHERE rider_id=$2 AND seen_at>clock_timestamp()-interval '60 seconds'
	) FROM offers WHERE id=$1`, id, rider).Scan(&state, &actionable)
	if err != nil {
		return order{}, err
	}
	if state == "ACCEPTED" {
		return o, nil
	}
	if state != "OPEN" || !actionable || o.Status != "READY" || o.Rider != nil || reserved == 0 {
		return order{}, conflict("offer_unavailable", "Offer expired or is no longer available")
	}
	if a.batching && active > 0 {
		var feasible bool
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM batch_plan($1,$2))`, rider, orderID).Scan(&feasible)
		if err != nil {
			return order{}, err
		}
		if !feasible {
			return order{}, conflict("route_unavailable", "This order no longer fits the rider's route")
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE offers SET state='ACCEPTED' WHERE id=$1 AND expires_at>clock_timestamp()`, id)
	if err != nil {
		return order{}, err
	}
	if tag.RowsAffected() == 0 {
		return order{}, conflict("offer_unavailable", "Offer expired")
	}
	if _, err = tx.Exec(ctx, `UPDATE riders SET reserved=reserved-1,active=active+1 WHERE id=$1`, rider); err != nil {
		return order{}, err
	}
	o, err = scanOrder(tx.QueryRow(ctx, `UPDATE orders SET rider_id=$2,revision=revision+1,updated_at=clock_timestamp()
		WHERE id=$1 RETURNING `+orderFields, orderID, rider))
	if err != nil {
		return order{}, err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM dispatch_jobs WHERE order_id=$1`, orderID); err != nil {
		return order{}, err
	}
	return o, tx.Commit(ctx)
}

type job struct{ orderID, leaseID string }

func (a *app) claim(ctx context.Context) (job, error) {
	var j job
	err := a.db.QueryRow(ctx, `WITH next AS (
		SELECT order_id FROM dispatch_jobs WHERE due_at<=clock_timestamp()
		AND (lease_until IS NULL OR lease_until<=clock_timestamp())
		ORDER BY due_at LIMIT 1 FOR UPDATE SKIP LOCKED
	) UPDATE dispatch_jobs j SET lease_until=clock_timestamp()+interval '15 seconds',lease_id=gen_random_uuid()
	FROM next WHERE j.order_id=next.order_id RETURNING j.order_id::text,j.lease_id::text`).Scan(&j.orderID, &j.leaseID)
	return j, err
}

func (a *app) dispatch(ctx context.Context) {
	tick := time.NewTicker(300 * time.Millisecond)
	defer tick.Stop()
	for {
		bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
		j, err := a.claim(bounded)
		if err == nil {
			err = a.processJob(bounded, j)
		}
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			continue
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			log.Printf("dispatch: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (a *app) processJob(ctx context.Context, j job) error {
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	o, err := lockedOrder(ctx, tx, j.orderID)
	if err != nil {
		return err
	}
	var live bool
	err = tx.QueryRow(ctx, `SELECT coalesce(lease_id=$2 AND lease_until>clock_timestamp(),false)
		FROM dispatch_jobs WHERE order_id=$1 FOR UPDATE`, j.orderID, j.leaseID).Scan(&live)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !live {
		return nil
	}
	if err != nil {
		return err
	}
	if o.Status != "READY" || o.Rider != nil {
		_, err = tx.Exec(ctx, `DELETE FROM dispatch_jobs WHERE order_id=$1`, o.ID)
		if err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	var previous, rider string
	var expires time.Time
	var expired bool
	err = tx.QueryRow(ctx, `SELECT id::text,rider_id::text,expires_at,expires_at<=clock_timestamp()
		FROM offers WHERE order_id=$1 AND state='OPEN'`, o.ID).Scan(&previous, &rider, &expires, &expired)
	if err == nil && !expired {
		return finishJob(ctx, tx, o.ID, expires)
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if previous != "" {
		if _, err = tx.Exec(ctx, `UPDATE riders SET reserved=reserved-1 WHERE id=$1`, rider); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE offers SET state='EXPIRED' WHERE id=$1`, previous); err != nil {
			return err
		}
		// Release the old rider lock before attempting to lock any new candidate.
		return finishJob(ctx, tx, o.ID, time.Now())
	}
	radius := a.radius
	if a.surge {
		var density float64
		err = tx.QueryRow(ctx, `WITH center AS (SELECT pickup,demo_session FROM actors WHERE id=$1)
			SELECT (SELECT count(*) FROM orders o JOIN actors p ON p.id=o.restaurant_id,center
			    WHERE o.status='READY' AND o.rider_id IS NULL AND ST_DWithin(p.pickup,center.pickup,$2)
			    AND p.demo_session IS NOT DISTINCT FROM center.demo_session)
			/ greatest(1.0,(SELECT coalesce(sum(r.capacity-r.active-r.reserved),0) FROM locations l
			    JOIN riders r ON r.id=l.rider_id JOIN actors rider_actor ON rider_actor.id=r.id,center
			    WHERE l.seen_at>clock_timestamp()-interval '60 seconds'
			    AND rider_actor.demo_session IS NOT DISTINCT FROM center.demo_session
			    AND ST_DWithin(l.point,center.pickup,$2)))::float8`, o.Restaurant, a.radius).Scan(&density)
		if err != nil {
			return err
		}
		if density > 2 {
			radius *= 2
		} else if density > 1 {
			radius *= 1.5
		}
	}
	err = tx.QueryRow(ctx, `WITH candidate AS (
		SELECT r.id FROM orders o JOIN actors a ON a.id=o.restaurant_id
		JOIN locations l ON ST_DWithin(l.point,a.pickup,$2) JOIN riders r ON r.id=l.rider_id
		JOIN actors rider_actor ON rider_actor.id=r.id AND rider_actor.demo_session IS NOT DISTINCT FROM a.demo_session
		WHERE o.id=$1 AND l.seen_at>clock_timestamp()-interval '60 seconds' AND r.active+r.reserved<r.capacity
		AND (NOT $3::bool OR (r.active+r.reserved<2 AND (r.active+r.reserved=0 OR
		    r.active=1 AND r.reserved=0 AND EXISTS(SELECT 1 FROM batch_plan(r.id,o.id)))))
		AND NOT EXISTS(SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.rider_id=r.id AND f.round=o.round)
		ORDER BY ST_Distance(l.point,a.pickup),r.id LIMIT 1 FOR UPDATE OF r SKIP LOCKED
	), reserved AS (
		UPDATE riders r SET reserved=r.reserved+1 FROM candidate WHERE r.id=candidate.id RETURNING r.id
	) INSERT INTO offers(order_id,rider_id,round,expires_at)
	SELECT o.id,r.id,o.round,clock_timestamp()+interval '30 seconds' FROM orders o,reserved r WHERE o.id=$1 RETURNING expires_at`,
		o.ID, radius, a.batching).Scan(&expires)
	if errors.Is(err, pgx.ErrNoRows) {
		// Do not immediately retry the most recent rider; give other riders time to come online.
		var reset bool
		err = tx.QueryRow(ctx, `SELECT coalesce(max(expires_at)<clock_timestamp()-interval '30 seconds',false)
			FROM offers WHERE order_id=$1 AND round=(SELECT round FROM orders WHERE id=$1)`, o.ID).Scan(&reset)
		if err != nil {
			return err
		}
		if reset {
			if _, err = tx.Exec(ctx, `UPDATE orders SET round=round+1 WHERE id=$1`, o.ID); err != nil {
				return err
			}
		}
		expires = time.Now().Add(2 * time.Second)
	} else if err != nil {
		return err
	}
	return finishJob(ctx, tx, o.ID, expires)
}

func finishJob(ctx context.Context, tx pgx.Tx, id string, due time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE dispatch_jobs SET due_at=$2,lease_id=NULL,lease_until=NULL WHERE order_id=$1`, id, due)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
