package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func validSignature(key, body []byte, header string, now time.Time) bool {
	parts := strings.Split(header, ",")
	if len(parts) != 2 {
		return false
	}
	t, ok := strings.CutPrefix(strings.TrimSpace(parts[0]), "t=")
	sig, okSig := strings.CutPrefix(strings.TrimSpace(parts[1]), "v1=")
	unix, err := strconv.ParseInt(t, 10, 64)
	if !ok || !okSig || err != nil || unix < now.Unix()-300 || unix > now.Unix()+300 {
		return false
	}
	want, err := hex.DecodeString(sig)
	if err != nil || len(want) != sha256.Size {
		return false
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(t + "."))
	mac.Write(body)
	return hmac.Equal(want, mac.Sum(nil))
}

func (a *app) payment(w http.ResponseWriter, r *http.Request, _ identity) error {
	body, err := readBody(w, r)
	if err != nil {
		return err
	}
	if !validSignature(a.webhookKey, body, r.Header.Get("X-Signature"), time.Now()) {
		return problem{401, "invalid_signature", "Invalid or expired webhook signature"}
	}
	var event struct {
		ID   string `json:"id"`
		Type string `json:"type"`
		Data struct {
			Order  string `json:"order_id"`
			Amount int64  `json:"amount"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &event) != nil || event.ID == "" || len(event.ID) > 200 || event.Type != "payment.succeeded" ||
		!validID(event.Data.Order) || event.Data.Amount <= 0 {
		return invalid("Invalid payment event")
	}
	ctx := r.Context()
	tx, err := a.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	o, err := lockedOrder(ctx, tx, event.Data.Order)
	if err != nil {
		return err
	}
	if o.Total != event.Data.Amount {
		return invalid("Payment amount doesn't match order total")
	}
	if err := recordPayment(ctx, tx, event.ID, o); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	respond(w, 200, map[string]bool{"received": true})
	return nil
}

func recordPayment(ctx context.Context, tx pgx.Tx, id string, o order) error {
	tag, err := tx.Exec(ctx, `INSERT INTO payment_events(id,order_id,amount,refund_pending)
		VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, id, o.ID, o.Total, o.Status == "CANCELLED")
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return conflict("payment_replay", "Payment or event was already recorded")
	}
	_, err = tx.Exec(ctx, `UPDATE orders SET paid=true,revision=revision+1 WHERE id=$1`, o.ID)
	return err
}
