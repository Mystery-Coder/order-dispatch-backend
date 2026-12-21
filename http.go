package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
)

func invalid(message string) error { return errors.New(message) }

type claims struct {
	Role string `json:"role"`
	jwt.RegisteredClaims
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
		item.Token, err = jwt.NewWithClaims(jwt.SigningMethodHS256, claims{role, jwt.RegisteredClaims{
			Issuer: "tomato-live", Subject: item.ID, ExpiresAt: jwt.NewNumericDate(time.Now().Add(24 * time.Hour)),
		}}).SignedString(a.jwtKey)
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
