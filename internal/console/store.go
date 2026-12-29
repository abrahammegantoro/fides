package console

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abrahammegantoro/fides/internal/outbox"
)

const (
	pageSize        = 50
	groupLimit      = 50
	activityLimit   = 200
	neighbours      = 10        // messages shown on each side of the current one
	payloadPreview  = 64 * 1024 // bytes
	maxReasonLength = 500       // characters
	// Protobuf can only be decoded whole, so more of it is read than is shown.
	maxProtobuf = 2 * 1024 * 1024 // bytes
)

var (
	errNotFound   = errors.New("message not found")
	errNotFailed  = errors.New("message is not failed")
	errOutOfOrder = errors.New("later messages are already published")
	errNoReason   = errors.New("a reason is required")
	errLongReason = fmt.Errorf("the reason must be at most %d characters", maxReasonLength)
)

// errorPattern hides the numbers in an error, such as sizes, so that the same
// problem ends up in one group.
const errorPattern = `regexp_replace(coalesce(last_error, ''), '[0-9]+', '#', 'g')`

type store struct {
	pool  *pgxpool.Pool
	table outbox.Table
	// blocks is true when a failed message holds back its aggregate.
	blocks bool
}

func (s store) query(ctx context.Context, sql string, args ...any) pgx.Rows {
	rows, _ := s.pool.Query(ctx, s.table.SQL(sql), args...) // rows also carries the error
	return rows
}

func (s store) queryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return s.pool.QueryRow(ctx, s.table.SQL(sql), args...)
}

type health struct {
	Pending       int
	OldestPending time.Duration
	// Blocked counts pending messages that wait behind a failed one.
	Blocked int
	// OldestReady is the longest wait among messages that aren't blocked, which
	// says whether the relay is keeping up.
	OldestReady       time.Duration
	Failed            int
	PublishedLastHour int
}

func (s store) health(ctx context.Context) (health, error) {
	var h health
	var oldest, oldestReady float64
	err := s.queryRow(ctx, `
		WITH retries AS (
			SELECT message_id, max(created_at) AS at FROM outbox.messages_actions WHERE action = 'retry' GROUP BY 1
		), pending AS (
			-- A retried message has only been ready since the retry.
			SELECT created_at, greatest(created_at, retries.at) AS ready_at, $1 AND EXISTS (
				SELECT 1 FROM outbox.messages failed
				WHERE failed.topic = m.topic AND failed.aggregate_id = m.aggregate_id
				  AND failed.seq < m.seq AND failed.status = 'failed'
			) AS blocked
			FROM outbox.messages m LEFT JOIN retries ON retries.message_id = m.id
			WHERE status = 'pending'
		)
		SELECT count(*), count(*) FILTER (WHERE blocked),
			coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8,
			coalesce(extract(epoch FROM now() - min(ready_at) FILTER (WHERE NOT blocked)), 0)::float8,
			(SELECT count(*) FROM outbox.messages WHERE status = 'failed'),
			(SELECT count(*) FROM outbox.messages
			 WHERE status = 'published' AND published_at > now() - interval '1 hour')
		FROM pending`, s.blocks,
	).Scan(&h.Pending, &h.Blocked, &oldest, &oldestReady, &h.Failed, &h.PublishedLastHour)
	h.OldestPending = seconds(oldest)
	h.OldestReady = seconds(oldestReady)
	return h, err
}

func seconds(s float64) time.Duration { return time.Duration(max(s, 0) * float64(time.Second)) }

type failureGroup struct {
	Topic, EventType string
	ErrorKey         string // identifies the error in a link
	Example          string
	Count            int
	First, Last      time.Time
}

func (s store) failureGroups(ctx context.Context) ([]failureGroup, error) {
	rows := s.query(ctx, `
		SELECT topic, event_type, md5(`+errorPattern+`), max(coalesce(last_error, '')),
			count(*), min(next_attempt_at), max(next_attempt_at)
		FROM outbox.messages WHERE status = 'failed'
		GROUP BY 1, 2, 3
		ORDER BY count(*) DESC, max(next_attempt_at) DESC
		LIMIT $1`, groupLimit)
	return pgx.CollectRows(rows, pgx.RowToStructByPos[failureGroup])
}

type filter struct {
	Search    string // a message ID or an aggregate ID
	Status    string
	Topic     string
	EventType string
	ErrorKey  string
	From, To  time.Time
	Before    int64 // only messages older than this seq
}

type summary struct {
	ID          string
	Seq         int64
	Topic       string
	AggregateID string
	EventType   string
	Status      string
	Attempts    int
	CreatedAt   time.Time
	LastError   string
}

const summaryColumns = `id::text, seq, topic, aggregate_id, event_type, status, attempts, created_at, coalesce(last_error, '')`

// list returns one page of messages, newest first, and whether there are more.
func (s store) list(ctx context.Context, f filter) (page []summary, more bool, err error) {
	var where []string
	var args []any
	add := func(condition string, value any) {
		args = append(args, value)
		where = append(where, strings.ReplaceAll(condition, "?", fmt.Sprintf("$%d", len(args))))
	}
	if f.Search != "" {
		if id, err := uuid.Parse(f.Search); err == nil {
			args = append(args, id.String())
			add(fmt.Sprintf("(id = $%d::uuid OR aggregate_id = ?)", len(args)), f.Search)
		} else {
			add("aggregate_id = ?", f.Search)
		}
	}
	if f.Status != "" {
		// Written out so PostgreSQL can use the index for that status.
		if !validStatus(f.Status) {
			return nil, false, fmt.Errorf("unknown status %q", f.Status)
		}
		where = append(where, "status = '"+f.Status+"'")
	}
	if f.Topic != "" {
		add("topic = ?", f.Topic)
	}
	if f.EventType != "" {
		add("event_type = ?", f.EventType)
	}
	if f.ErrorKey != "" {
		add("md5("+errorPattern+") = ?", f.ErrorKey)
	}
	if !f.From.IsZero() {
		add("created_at >= ?", f.From)
	}
	if !f.To.IsZero() {
		add("created_at < ?", f.To)
	}
	if f.Before > 0 {
		add("seq < ?", f.Before)
	}
	sql := `SELECT ` + summaryColumns + ` FROM outbox.messages`
	if len(where) > 0 {
		sql += ` WHERE ` + strings.Join(where, " AND ")
	}
	sql += fmt.Sprintf(` ORDER BY seq DESC LIMIT %d`, pageSize+1)
	rows := s.query(ctx, sql, args...)
	page, err = pgx.CollectRows(rows, pgx.RowToStructByPos[summary])
	if len(page) > pageSize {
		return page[:pageSize], true, err
	}
	return page, false, err
}

func validStatus(status string) bool {
	switch status {
	case "pending", "published", "failed", "skipped":
		return true
	}
	return false
}

type detail struct {
	summary
	ContentType   string
	MessageType   *string
	Headers       map[string]any
	NextAttemptAt time.Time
	PublishedAt   *time.Time
	Payload       []byte // at most payloadPreview bytes, or maxProtobuf for Protobuf
	PayloadSize   int
	// Related are nearby messages for the same topic and aggregate, oldest first.
	Related []summary
	// BlockedBy is the failed message this one waits for, if any.
	BlockedBy string
	// LaterPublished counts later messages for the aggregate that were published.
	LaterPublished int
	// Waiting counts later messages for the aggregate that are pending.
	Waiting int
	Actions []action
}

func (s store) detail(ctx context.Context, id string) (detail, error) {
	var d detail
	err := s.queryRow(ctx, `
		SELECT `+summaryColumns+`, content_type, message_type, headers, next_attempt_at, published_at,
			substring(payload FROM 1 FOR CASE content_type WHEN 'application/x-protobuf' THEN $3::int ELSE $2::int END),
			octet_length(payload)
		FROM outbox.messages WHERE id = $1`, id, payloadPreview, maxProtobuf,
	).Scan(&d.ID, &d.Seq, &d.Topic, &d.AggregateID, &d.EventType, &d.Status, &d.Attempts, &d.CreatedAt, &d.LastError,
		&d.ContentType, &d.MessageType, &d.Headers, &d.NextAttemptAt, &d.PublishedAt, &d.Payload, &d.PayloadSize)
	if errors.Is(err, pgx.ErrNoRows) {
		return d, errNotFound
	}
	if err != nil {
		return d, err
	}

	rows := s.query(ctx, `
		SELECT * FROM (
			(SELECT `+summaryColumns+` FROM outbox.messages
			 WHERE topic = $1 AND aggregate_id = $2 AND seq <= $3 ORDER BY seq DESC LIMIT $4 + 1)
			UNION ALL
			(SELECT `+summaryColumns+` FROM outbox.messages
			 WHERE topic = $1 AND aggregate_id = $2 AND seq > $3 ORDER BY seq LIMIT $4)
		) nearby ORDER BY seq`, d.Topic, d.AggregateID, d.Seq, neighbours)
	if d.Related, err = pgx.CollectRows(rows, pgx.RowToStructByPos[summary]); err != nil {
		return d, err
	}
	err = s.queryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'published'), count(*) FILTER (WHERE status = 'pending')
		FROM outbox.messages WHERE topic = $1 AND aggregate_id = $2 AND seq > $3`,
		d.Topic, d.AggregateID, d.Seq).Scan(&d.LaterPublished, &d.Waiting)
	if err != nil {
		return d, err
	}
	if s.blocks && d.Status == "pending" {
		err = s.queryRow(ctx, `
			SELECT id::text FROM outbox.messages
			WHERE topic = $1 AND aggregate_id = $2 AND seq < $3 AND status = 'failed'
			ORDER BY seq LIMIT 1`, d.Topic, d.AggregateID, d.Seq).Scan(&d.BlockedBy)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return d, err
		}
	}
	d.Actions, err = s.actions(ctx, `WHERE message_id = $1`, d.ID)
	return d, err
}

type action struct {
	MessageID   string
	Action      string
	Reason      string
	Topic       string
	AggregateID string
	EventType   string
	LastError   string
	At          time.Time
}

func (s store) activity(ctx context.Context) ([]action, error) { return s.actions(ctx, "") }

func (s store) actions(ctx context.Context, where string, args ...any) ([]action, error) {
	rows := s.query(ctx, `
		SELECT message_id::text, action, coalesce(reason, ''), topic, aggregate_id, event_type,
			coalesce(last_error, ''), created_at
		FROM outbox.messages_actions `+where+` ORDER BY id DESC LIMIT `+fmt.Sprint(activityLimit), args...)
	return pgx.CollectRows(rows, pgx.RowToStructByPos[action])
}

// retry makes a failed message pending again. The relay publishes it. Unless
// confirmed, it refuses when that would put the aggregate's events out of order.
func (s store) retry(ctx context.Context, id string, confirmed bool) error {
	return s.change(ctx, id, "retry", "", func(tx pgx.Tx) error {
		if !confirmed {
			var later bool
			err := tx.QueryRow(ctx, s.table.SQL(`
				SELECT EXISTS (
					SELECT 1 FROM outbox.messages later JOIN outbox.messages m USING (topic, aggregate_id)
					WHERE m.id = $1 AND later.seq > m.seq AND later.status = 'published'
				)`), id).Scan(&later)
			if err != nil {
				return err
			}
			if later {
				return errOutOfOrder
			}
		}
		_, err := tx.Exec(ctx, s.table.SQL(`
			UPDATE outbox.messages SET status = 'pending', attempts = 0, next_attempt_at = now()
			WHERE id = $1`), id)
		return err
	})
}

// skip gives up on a failed message, which lets later ones for its aggregate through.
func (s store) skip(ctx context.Context, id, reason string) error {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return errNoReason
	}
	if len([]rune(reason)) > maxReasonLength {
		return errLongReason
	}
	return s.change(ctx, id, "skip", reason, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, s.table.SQL(`UPDATE outbox.messages SET status = 'skipped' WHERE id = $1`), id)
		return err
	})
}

// change locks a failed message, changes it and logs that, all or nothing. If
// two people act on the same message, the second gets errNotFailed.
func (s store) change(ctx context.Context, id, name, reason string, apply func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var status string
		err := tx.QueryRow(ctx, s.table.SQL(`SELECT status FROM outbox.messages WHERE id = $1 FOR UPDATE`), id).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotFound
		}
		if err != nil {
			return err
		}
		if status != "failed" {
			return errNotFailed
		}
		if err := apply(tx); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, s.table.SQL(`
			INSERT INTO outbox.messages_actions (message_id, action, reason, topic, aggregate_id, event_type, last_error)
			SELECT id, $2, nullif($3, ''), topic, aggregate_id, event_type, last_error
			FROM outbox.messages WHERE id = $1`), id, name, reason)
		return err
	})
}
