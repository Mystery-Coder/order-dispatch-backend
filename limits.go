package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
)

func (a *app) allow(ctx context.Context, bucket, subject string) error {
	limits := map[string][2]float64{
		"location": {8, 1}, "orders": {400, 10}, "eval": {12, 0.2}, "support": {8, 0.2}, "track": {20, 1}, "demo": {6, 0.1},
	}
	limit := limits[bucket]
	var tokens float64
	err := a.db.QueryRow(ctx, `INSERT INTO rate_buckets(bucket,subject,tokens,updated_at)
		VALUES($1,$2,$3::float8-1,clock_timestamp())
		ON CONFLICT(bucket,subject) DO UPDATE
		SET tokens=least($3,rate_buckets.tokens+greatest(0,extract(epoch FROM clock_timestamp()-rate_buckets.updated_at))*$4::float8)-1,
		    updated_at=clock_timestamp()
		WHERE least($3,rate_buckets.tokens+greatest(0,extract(epoch FROM clock_timestamp()-rate_buckets.updated_at))*$4::float8)>=1
		RETURNING tokens`, bucket, subject, limit[0], limit[1]).Scan(&tokens)
	if errors.Is(err, pgx.ErrNoRows) {
		return limited()
	}
	return err
}

func (a *app) openStream(ctx context.Context, actor string) (string, error) {
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SELECT id FROM actors WHERE id=$1 FOR UPDATE`, actor); err != nil {
		return "", err
	}
	var lease string
	err = tx.QueryRow(ctx, `INSERT INTO stream_leases(actor_id,expires_at)
		SELECT $1,clock_timestamp()+interval '45 seconds' WHERE
		(SELECT count(*) FROM stream_leases WHERE actor_id=$1 AND expires_at>clock_timestamp())<5
		RETURNING id::text`, actor).Scan(&lease)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", limited()
	}
	if err != nil {
		return "", err
	}
	return lease, tx.Commit(ctx)
}

func (a *app) cleanLimits(ctx context.Context) {
	tick := time.NewTicker(5 * time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			for _, query := range []string{`DELETE FROM rate_buckets WHERE updated_at<clock_timestamp()-interval '1 hour'`,
				`DELETE FROM stream_leases WHERE expires_at<clock_timestamp()`} {
				if _, err := a.db.Exec(ctx, query); err != nil && ctx.Err() == nil {
					log.Printf("limits cleanup: %v", err)
				}
			}
		}
	}
}
