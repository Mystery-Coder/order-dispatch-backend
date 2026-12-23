package main

import (
	"net/http"
	"time"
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
