// Package relay publishes messages from the outbox table.
//
// Delivery is at least once: if the relay stops after Kafka accepts a message
// but before that is saved, the message is published again.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abrahammegantoro/fides/internal/config"
	"github.com/abrahammegantoro/fides/internal/outbox"
)

const (
	databaseTimeout = 30 * time.Second
	pingTimeout     = 5 * time.Second

	firstPause   = time.Second
	longestPause = 30 * time.Second

	cleanupInterval  = time.Minute
	cleanupBatchSize = 1000

	maxErrorLength = 2000
)

var (
	// ErrRejected marks a publish error caused by the message itself or its
	// topic. Only these errors use up a message's attempts.
	ErrRejected = errors.New("rejected by Kafka")

	errKafkaUnavailable = errors.New("Kafka is unavailable")
)

// Message is a row to publish.
type Message struct {
	ID          string
	Topic       string
	AggregateID string
	EventType   string
	Payload     []byte
	ContentType string
	MessageType *string // Protobuf only
	Headers     map[string]any

	attempts int
}

// Publisher sends messages to Kafka.
type Publisher interface {
	// Publish returns one result per message, in the same order.
	Publish(ctx context.Context, messages []Message) []error
	// Ping reports whether Kafka can be reached.
	Ping(ctx context.Context) error
}

type Relay struct {
	pool      *pgxpool.Pool
	publisher Publisher
	table     outbox.Table
	settings  config.Relay
	log       *slog.Logger
}

func New(pool *pgxpool.Pool, publisher Publisher, table outbox.Table, settings config.Relay, log *slog.Logger) *Relay {
	return &Relay{pool: pool, publisher: publisher, table: table, settings: settings, log: log}
}

// Run publishes messages until ctx is cancelled, then finishes the current batch.
func (r *Relay) Run(ctx context.Context) {
	cleanupDone := make(chan struct{})
	go func() {
		defer close(cleanupDone)
		r.runCleanup(ctx)
	}()
	defer func() { <-cleanupDone }()

	var pause time.Duration // above 0 while PostgreSQL or Kafka is unavailable
	for ctx.Err() == nil {
		claimed, err := r.next(ctx, pause > 0)
		switch {
		case ctx.Err() != nil && errors.Is(err, context.Canceled):
			return
		case err != nil:
			pause = min(max(pause*2, firstPause), longestPause)
			r.log.Warn("relay paused", "retry_in", pause, "error", err)
			sleep(ctx, pause)
			continue
		case pause > 0:
			r.log.Info("relay resumed")
			pause = 0
		}
		if claimed == 0 {
			sleep(ctx, r.settings.PollInterval)
		}
	}
}

// next publishes one batch. After an outage it checks Kafka before locking rows.
func (r *Relay) next(ctx context.Context, paused bool) (claimed int, err error) {
	if paused {
		if err := r.ping(ctx); err != nil {
			return 0, err
		}
	}
	return r.publishBatch(ctx)
}

func (r *Relay) ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := r.publisher.Ping(ctx); err != nil {
		return fmt.Errorf("%w: %w", errKafkaUnavailable, err)
	}
	return nil
}

// publishBatch claims, publishes and saves the result of one batch.
//
// The rows stay locked in one transaction throughout. If the relay dies,
// PostgreSQL drops the locks and the messages are still pending.
func (r *Relay) publishBatch(ctx context.Context) (claimed int, err error) {
	// Shutting down must not cut a batch short: that would only cause duplicates.
	ctx = context.WithoutCancel(ctx)

	tx, messages, err := r.claim(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
		defer cancel()
		_ = tx.Rollback(ctx) // does nothing after a commit
	}()
	if len(messages) == 0 {
		return 0, nil
	}

	publishCtx, cancel := context.WithTimeout(ctx, r.settings.PublishTimeout)
	results := r.publisher.Publish(publishCtx, messages)
	cancel()

	var published []string
	var unclear bool
	for i, err := range results {
		switch {
		case err == nil:
			published = append(published, messages[i].ID)
		case !errors.Is(err, ErrRejected):
			unclear = true
		}
	}
	// An error that isn't about the message may mean Kafka is down. If so, leave
	// those messages as they are. If not, try them later without using an attempt.
	var outage error
	if unclear {
		outage = r.ping(ctx)
	}

	ctx, cancel = context.WithTimeout(ctx, databaseTimeout)
	defer cancel()
	if err := r.savePublished(ctx, tx, published); err != nil {
		return 0, err
	}
	for i, err := range results {
		switch {
		case err == nil:
		case errors.Is(err, ErrRejected):
			if err := r.saveRejected(ctx, tx, messages[i], err); err != nil {
				return 0, err
			}
		case outage == nil:
			if err := r.postpone(ctx, tx, messages[i], err); err != nil {
				return 0, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("save results: %w", err)
	}
	if len(published) > 0 {
		r.log.Info("published", "count", len(published))
	}
	return len(messages), outage
}

// claim locks the next messages. For each topic and aggregate only the oldest
// unfinished message qualifies, even if another relay has it locked, so two
// relays can never publish an aggregate's messages out of order.
func (r *Relay) claim(ctx context.Context) (pgx.Tx, []Message, error) {
	ctx, cancel := context.WithTimeout(ctx, databaseTimeout)
	defer cancel()

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	rows, _ := tx.Query(ctx, r.table.SQL(`
		SELECT id::text, topic, aggregate_id, event_type, payload, content_type, message_type, headers, attempts
		FROM outbox.messages m
		WHERE status = 'pending' AND next_attempt_at <= now()
		  AND NOT EXISTS (
			SELECT 1 FROM outbox.messages earlier
			WHERE earlier.topic = m.topic AND earlier.aggregate_id = m.aggregate_id AND earlier.seq < m.seq
			  AND earlier.status IN ('pending', 'failed')
			  AND (earlier.status = 'pending' OR $1)
		  )
		ORDER BY seq
		LIMIT $2
		FOR UPDATE OF m SKIP LOCKED`),
		r.settings.OnFailure == config.Block, r.settings.BatchSize)
	messages, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Message, error) {
		var m Message
		err := row.Scan(&m.ID, &m.Topic, &m.AggregateID, &m.EventType, &m.Payload,
			&m.ContentType, &m.MessageType, &m.Headers, &m.attempts)
		return m, err
	})
	if err != nil {
		_ = tx.Rollback(ctx)
		return nil, nil, fmt.Errorf("claim messages: %w", err)
	}
	return tx, messages, nil
}

func (r *Relay) savePublished(ctx context.Context, tx pgx.Tx, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	sql := r.table.SQL(`UPDATE outbox.messages
		SET status = 'published', attempts = attempts + 1, published_at = clock_timestamp()
		WHERE id = ANY($1::uuid[])`)
	if r.settings.AfterPublish == config.Delete {
		sql = r.table.SQL(`DELETE FROM outbox.messages WHERE id = ANY($1::uuid[])`)
	}
	if _, err := tx.Exec(ctx, sql, ids); err != nil {
		return fmt.Errorf("save published messages: %w", err)
	}
	return nil
}

func (r *Relay) saveRejected(ctx context.Context, tx pgx.Tx, m Message, cause error) error {
	attempts := m.attempts + 1
	status, wait := "pending", backoff(r.settings.Retry, attempts)
	log := r.log.With("id", m.ID, "topic", m.Topic, "event_type", m.EventType, "attempts", attempts, "error", cause)
	if attempts >= r.settings.Retry.MaxAttempts {
		status, wait = "failed", 0
		log.Error("message failed")
	} else {
		log.Warn("message rejected", "retry_in", wait)
	}
	_, err := tx.Exec(ctx, r.table.SQL(`
		UPDATE outbox.messages
		SET status = $2, attempts = $3, last_error = $4,
		    next_attempt_at = clock_timestamp() + make_interval(secs => $5)
		WHERE id = $1`),
		m.ID, status, attempts, errorText(cause), wait.Seconds())
	if err != nil {
		return fmt.Errorf("save rejected message: %w", err)
	}
	return nil
}

func (r *Relay) postpone(ctx context.Context, tx pgx.Tx, m Message, cause error) error {
	wait := r.settings.Retry.MaxBackoff
	r.log.Warn("message postponed", "id", m.ID, "topic", m.Topic, "retry_in", wait, "error", cause)
	_, err := tx.Exec(ctx, r.table.SQL(`
		UPDATE outbox.messages
		SET last_error = $2, next_attempt_at = clock_timestamp() + make_interval(secs => $3)
		WHERE id = $1`),
		m.ID, errorText(cause), wait.Seconds())
	if err != nil {
		return fmt.Errorf("postpone message: %w", err)
	}
	return nil
}

func (r *Relay) runCleanup(ctx context.Context) {
	if r.settings.AfterPublish != config.DeleteAfter {
		return
	}
	for ctx.Err() == nil {
		deleted, err := r.cleanup(ctx)
		if err != nil && ctx.Err() == nil {
			r.log.Warn("cleanup failed", "error", err)
		}
		if deleted > 0 {
			r.log.Info("deleted old published messages", "count", deleted)
		}
		sleep(ctx, cleanupInterval)
	}
}

// cleanup deletes published messages older than the retention time, in small
// batches so it never holds many locks.
func (r *Relay) cleanup(ctx context.Context) (deleted int64, err error) {
	for {
		batchCtx, cancel := context.WithTimeout(ctx, databaseTimeout)
		tag, err := r.pool.Exec(batchCtx, r.table.SQL(`
			DELETE FROM outbox.messages WHERE id IN (
				SELECT id FROM outbox.messages
				WHERE status = 'published' AND published_at < now() - make_interval(secs => $1)
				ORDER BY published_at
				LIMIT $2
				FOR UPDATE SKIP LOCKED
			)`), r.settings.Retention.Seconds(), cleanupBatchSize)
		cancel()
		deleted += tag.RowsAffected()
		if err != nil || tag.RowsAffected() < cleanupBatchSize {
			return deleted, err
		}
	}
}

// backoff returns the wait after the given attempt: it doubles up to the maximum.
func backoff(retry config.Retry, attempt int) time.Duration {
	wait := retry.InitialBackoff
	for i := 1; i < attempt && wait < retry.MaxBackoff; i++ {
		wait *= 2
	}
	return min(wait, retry.MaxBackoff)
}

// errorText makes an error safe to store: PostgreSQL rejects NUL and invalid UTF-8.
func errorText(err error) string {
	text := strings.ReplaceAll(err.Error(), "\x00", "")
	if len(text) > maxErrorLength {
		text = text[:maxErrorLength]
	}
	return strings.ToValidUTF8(text, "")
}

func sleep(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
