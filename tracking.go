package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

type fix struct {
	Lat  float64   `json:"lat"`
	Lng  float64   `json:"lng"`
	Seen time.Time `json:"seen_at"`
}

type tracking struct {
	Order    order `json:"order"`
	Location *fix  `json:"location"`
	ETA      *int  `json:"eta_seconds"`
	Stale    bool  `json:"location_stale"`
}

func (a *app) tracking(ctx context.Context, id string) (tracking, error) {
	var t tracking
	var f fix
	var seen *time.Time
	var meters *float64
	sql := `SELECT o.id::text,o.customer_id::text,o.restaurant_id::text,o.rider_id::text,
		o.status,o.total,o.paid,o.revision,o.created_at,o.updated_at,
		coalesce(ST_Y(l.point::geometry),0),coalesce(ST_X(l.point::geometry),0),l.seen_at,
		CASE WHEN o.status NOT IN ('READY','PICKED_UP') THEN NULL
		     ELSE coalesce(route.meters, CASE WHEN o.status='READY' THEN
		       ST_Distance(l.point,p.pickup)+ST_Distance(p.pickup,o.destination)
		       ELSE ST_Distance(l.point,o.destination) END) END
		FROM orders o JOIN actors p ON p.id=o.restaurant_id LEFT JOIN locations l ON l.rider_id=o.rider_id
		LEFT JOIN LATERAL (
		    SELECT plan.second_m AS meters FROM batch_plan(o.rider_id,o.id) plan
		    WHERE $2::bool AND o.status IN ('READY','PICKED_UP')
		) route ON true WHERE o.id=$1`
	o := &t.Order
	err := a.db.QueryRow(ctx, sql, id, a.batching).Scan(&o.ID, &o.Customer, &o.Restaurant, &o.Rider, &o.Status,
		&o.Total, &o.Paid, &o.Revision, &o.Created, &o.Updated, &f.Lat, &f.Lng, &seen, &meters)
	if err != nil {
		return t, err
	}
	if o.Rider == nil || o.Status == "DELIVERED" || o.Status == "CANCELLED" {
		return t, nil
	}
	t.Stale = seen == nil || time.Since(*seen) >= 60*time.Second
	if !t.Stale {
		f.Seen = *seen
		t.Location = &f
		if meters != nil {
			seconds := int(math.Ceil(*meters * 1.25 / 5.5))
			if o.Status == "READY" {
				seconds += 90
			}
			t.ETA = &seconds
		}
	}
	return t, nil
}

func writeEvent(w http.ResponseWriter, controller *http.ResponseController, kind string, revision int64, data any) error {
	_ = controller.SetWriteDeadline(time.Now().Add(5 * time.Second))
	defer controller.SetWriteDeadline(time.Time{})
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if _, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", revision, kind, payload); err != nil {
		return err
	}
	return controller.Flush()
}

func (a *app) track(w http.ResponseWriter, r *http.Request, who identity) error {
	id := r.PathValue("id")
	if !validID(id) {
		return invalid("Invalid order ID")
	}
	ctx := r.Context()
	current, err := a.tracking(ctx, id)
	if err != nil {
		return err
	}
	if current.Order.Customer != who.id {
		return forbidden()
	}
	lease, err := a.openStream(ctx, who.id)
	if err != nil {
		return err
	}
	defer func() {
		release, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = a.db.Exec(release, `DELETE FROM stream_leases WHERE id=$1`, lease)
	}()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	controller := http.NewResponseController(w)
	revision := current.Order.Revision
	if resume, err := strconv.ParseInt(r.Header.Get("Last-Event-ID"), 10, 64); err == nil && resume > 0 && resume < revision {
		if a.streamHistory(ctx, w, controller, id, resume, revision) != nil {
			return nil
		}
	}
	if writeEvent(w, controller, "snapshot", revision, current) != nil {
		return nil
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-heartbeat.C:
			tag, err := a.db.Exec(ctx, `UPDATE stream_leases SET expires_at=clock_timestamp()+interval '45 seconds' WHERE id=$1`, lease)
			if err != nil || tag.RowsAffected() != 1 || writeEvent(w, controller, "heartbeat", revision, map[string]bool{"ok": true}) != nil {
				return nil
			}
		case <-tick.C:
			next, err := a.tracking(ctx, id)
			if err != nil {
				return nil
			}
			if next.Order.Revision != revision {
				if a.streamHistory(ctx, w, controller, id, revision, next.Order.Revision) != nil {
					return nil
				}
				revision = next.Order.Revision
			}
			if current.Order.Revision != revision || current.Stale != next.Stale ||
				current.Location == nil && next.Location != nil ||
				current.Location != nil && (next.Location == nil || !current.Location.Seen.Equal(next.Location.Seen)) ||
				!sameETA(current.ETA, next.ETA) {
				if writeEvent(w, controller, "tracking", revision, next) != nil {
					return nil
				}
			}
			current = next
		}
	}
}

func sameETA(a, b *int) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }

func (a *app) streamHistory(ctx context.Context, w http.ResponseWriter, c *http.ResponseController, id string, after, through int64) error {
	rows, err := a.db.Query(ctx, `SELECT revision,status,rider_id::text,created_at FROM order_events
		WHERE order_id=$1 AND revision>$2 AND revision<=$3 ORDER BY revision`, id, after, through)
	if err != nil {
		return err
	}
	type event struct {
		Revision int64     `json:"revision"`
		Status   string    `json:"status"`
		Rider    *string   `json:"rider_id"`
		At       time.Time `json:"at"`
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[event])
	if err != nil {
		return err
	}
	for _, e := range list {
		if err := writeEvent(w, c, "status", e.Revision, e); err != nil {
			return err
		}
	}
	return nil
}
