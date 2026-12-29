package migrations_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/abrahammegantoro/fides/internal/testdb"
)

func TestNewMessageDefaults(t *testing.T) {
	conn := testdb.New(t)
	var status string
	var attempts int
	var due bool
	err := conn.QueryRow(context.Background(), `
		INSERT INTO outbox.messages (topic, aggregate_id, event_type, payload, content_type)
		VALUES ('orders', 'order-1', 'OrderCreated', '{}', 'application/json')
		RETURNING status, attempts, next_attempt_at <= now()`).Scan(&status, &attempts, &due)
	if err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempts != 0 || !due {
		t.Errorf("status=%q attempts=%d due=%v, want a pending, untried message that is due now", status, attempts, due)
	}
}

func TestConstraints(t *testing.T) {
	conn := testdb.New(t)
	const checkViolation = "23514"

	tests := []struct {
		name     string
		columns  string
		values   string
		wantCode string
	}{
		{"json", "content_type", "'application/json'", ""},
		{"protobuf with message type", "content_type, message_type", "'application/x-protobuf', 'orders.v1.OrderCancelled'", ""},
		{"protobuf without message type", "content_type", "'application/x-protobuf'", checkViolation},
		{"unknown content type", "content_type", "'text/plain'", checkViolation},
		{"unknown status", "content_type, status", "'application/json', 'done'", checkViolation},
		{"published without a time", "content_type, status", "'application/json', 'published'", checkViolation},
		{"published with a time", "content_type, status, published_at", "'application/json', 'published', now()", ""},
		{"pending with a published time", "content_type, published_at", "'application/json', now()", checkViolation},
		{"headers that are not an object", "content_type, headers", "'application/json', '[]'", checkViolation},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := conn.Exec(context.Background(), fmt.Sprintf(`
				INSERT INTO outbox.messages (topic, aggregate_id, event_type, payload, %s)
				VALUES ('orders', 'order-1', 'OrderCreated', '\x00ff', %s)`, tt.columns, tt.values))
			var code string
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				code = pgErr.Code
			} else if err != nil {
				t.Fatal(err)
			}
			if code != tt.wantCode {
				t.Errorf("error code = %q, want %q (%v)", code, tt.wantCode, err)
			}
		})
	}
}
