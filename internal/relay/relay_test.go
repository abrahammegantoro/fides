package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abrahammegantoro/fides/internal/config"
	"github.com/abrahammegantoro/fides/internal/outbox"
	"github.com/abrahammegantoro/fides/internal/testdb"
)

// fakeKafka records what it accepts and fails on request.
type fakeKafka struct {
	mu       sync.Mutex
	accepted []string // event types, in order
	result   func(Message) error
	pingErr  error
	onSend   func([]Message)
}

func (f *fakeKafka) Publish(_ context.Context, messages []Message) []error {
	if f.onSend != nil {
		f.onSend(messages)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	results := make([]error, len(messages))
	for i, m := range messages {
		if f.result != nil {
			results[i] = f.result(m)
		}
		if results[i] == nil {
			f.accepted = append(f.accepted, m.EventType)
		}
	}
	return results
}

func (f *fakeKafka) Ping(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pingErr
}

func (f *fakeKafka) set(result func(Message) error, pingErr error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.result, f.pingErr = result, pingErr
}

func (f *fakeKafka) sent() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.accepted)
}

func settings() config.Relay {
	s := config.Default().Relay
	s.PollInterval = 10 * time.Millisecond
	s.Retry.MaxAttempts = 3
	return s
}

func newRelay(pool *pgxpool.Pool, k Publisher, s config.Relay) *Relay {
	return New(pool, k, outbox.Default, s, slog.New(slog.DiscardHandler))
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

// add inserts a pending message. The event type doubles as its name in tests.
func add(t *testing.T, pool *pgxpool.Pool, aggregateID, eventType string) {
	t.Helper()
	exec(t, pool, `
		INSERT INTO outbox.messages (topic, aggregate_id, event_type, payload, content_type)
		VALUES ('orders', $1, $2, '{}', 'application/json')`, aggregateID, eventType)
}

func makeDue(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	exec(t, pool, `UPDATE outbox.messages SET next_attempt_at = now() WHERE status = 'pending'`)
}

func batch(t *testing.T, r *Relay) int {
	t.Helper()
	n, err := r.publishBatch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

type row struct {
	Status   string
	Attempts int
	Error    string
}

func find(t *testing.T, pool *pgxpool.Pool, eventType string) row {
	t.Helper()
	var r row
	err := pool.QueryRow(context.Background(), `
		SELECT status, attempts, coalesce(last_error, '') FROM outbox.messages WHERE event_type = $1`, eventType,
	).Scan(&r.Status, &r.Attempts, &r.Error)
	if err != nil {
		t.Fatalf("find %s: %v", eventType, err)
	}
	return r
}

func wantRow(t *testing.T, pool *pgxpool.Pool, eventType, status string, attempts int) {
	t.Helper()
	if got := find(t, pool, eventType); got.Status != status || got.Attempts != attempts {
		t.Errorf("%s = %+v, want status %s after %d attempts", eventType, got, status, attempts)
	}
}

func wantSent(t *testing.T, k *fakeKafka, want ...string) {
	t.Helper()
	if got := k.sent(); !reflect.DeepEqual(got, want) && len(got)+len(want) > 0 {
		t.Errorf("sent %v, want %v", got, want)
	}
}

func reject(names ...string) func(Message) error {
	return func(m Message) error {
		if slices.Contains(names, m.EventType) {
			return fmt.Errorf("%w: too large", ErrRejected)
		}
		return nil
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPublishesOneMessagePerAggregateInOrder(t *testing.T) {
	t.Parallel()
	pool, k := testdb.New(t), &fakeKafka{}
	r := newRelay(pool, k, settings())
	add(t, pool, "a", "a1")
	add(t, pool, "a", "a2")
	add(t, pool, "b", "b1")

	for i, want := range []int{2, 1, 0} {
		if got := batch(t, r); got != want {
			t.Errorf("batch %d claimed %d, want %d", i+1, got, want)
		}
	}
	wantSent(t, k, "a1", "b1", "a2")
	wantRow(t, pool, "a2", "published", 1)
}

func TestSameAggregateIDInAnotherTopicIsIndependent(t *testing.T) {
	t.Parallel()
	pool, k := testdb.New(t), &fakeKafka{}
	add(t, pool, "1", "order")
	add(t, pool, "1", "customer")
	exec(t, pool, `UPDATE outbox.messages SET topic = 'customers' WHERE event_type = 'customer'`)
	if got := batch(t, newRelay(pool, k, settings())); got != 2 {
		t.Errorf("claimed %d, want both", got)
	}
}

func TestRejectedMessageRetriesThenFails(t *testing.T) {
	t.Parallel()
	pool, k := testdb.New(t), &fakeKafka{result: reject("bad")}
	r := newRelay(pool, k, settings())
	add(t, pool, "a", "bad")

	for attempt := 1; attempt <= 2; attempt++ {
		if got := batch(t, r); got != 1 {
			t.Fatalf("attempt %d claimed %d, want 1", attempt, got)
		}
		wantRow(t, pool, "bad", "pending", attempt)
		if got := batch(t, r); got != 0 {
			t.Fatalf("claimed again during the backoff")
		}
		makeDue(t, pool)
	}
	batch(t, r)
	wantRow(t, pool, "bad", "failed", 3)
	if got := find(t, pool, "bad").Error; !strings.Contains(got, "too large") {
		t.Errorf("last_error = %q, want the cause", got)
	}
	makeDue(t, pool)
	if got := batch(t, r); got != 0 {
		t.Error("claimed a failed message")
	}
}

func TestRetriedMessageCanSucceed(t *testing.T) {
	t.Parallel()
	pool, k := testdb.New(t), &fakeKafka{result: reject("a1")}
	r := newRelay(pool, k, settings())
	add(t, pool, "a", "a1")
	batch(t, r)
	k.set(nil, nil)
	makeDue(t, pool)
	batch(t, r)
	wantRow(t, pool, "a1", "published", 2)
}

func TestOnFailure(t *testing.T) {
	tests := []struct {
		onFailure config.OnFailure
		wantSent  []string
	}{
		{config.Block, []string{"b1"}},
		{config.Continue, []string{"b1", "a2"}},
	}
	for _, tt := range tests {
		t.Run(string(tt.onFailure), func(t *testing.T) {
			t.Parallel()
			pool, k := testdb.New(t), &fakeKafka{result: reject("a1")}
			s := settings()
			s.OnFailure = tt.onFailure
			s.Retry.MaxAttempts = 2
			r := newRelay(pool, k, s)
			add(t, pool, "a", "a1")
			add(t, pool, "a", "a2")
			add(t, pool, "b", "b1")

			// While a1 can still be retried, a2 waits in both modes.
			batch(t, r)
			batch(t, r)
			wantSent(t, k, "b1")

			makeDue(t, pool)
			batch(t, r)
			wantRow(t, pool, "a1", "failed", 2)
			batch(t, r)
			wantSent(t, k, tt.wantSent...)
		})
	}
}

func TestSkippedMessageUnblocksItsAggregate(t *testing.T) {
	t.Parallel()
	pool, k := testdb.New(t), &fakeKafka{}
	add(t, pool, "a", "a1")
	add(t, pool, "a", "a2")
	exec(t, pool, `UPDATE outbox.messages SET status = 'skipped' WHERE event_type = 'a1'`)
	batch(t, newRelay(pool, k, settings()))
	wantSent(t, k, "a2")
}

func TestOutageUsesNoAttempts(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	down := errors.New("connection refused")
	// Kafka goes down partway through: ok was accepted, lost was not.
	k := &fakeKafka{pingErr: down, result: func(m Message) error {
		if m.EventType == "lost" {
			return down
		}
		return nil
	}}
	r := newRelay(pool, k, settings())
	add(t, pool, "a", "ok")
	add(t, pool, "b", "lost")

	if _, err := r.publishBatch(context.Background()); !errors.Is(err, errKafkaUnavailable) {
		t.Fatalf("error = %v, want an outage", err)
	}
	wantRow(t, pool, "ok", "published", 1)
	wantRow(t, pool, "lost", "pending", 0)

	// It is due again at once when Kafka returns.
	k.set(nil, nil)
	batch(t, r)
	wantRow(t, pool, "lost", "published", 1)
}

func TestUnclearErrorPostponesWithoutUsingAnAttempt(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	k := &fakeKafka{result: func(Message) error { return errors.New("partition has no leader") }}
	r := newRelay(pool, k, settings())
	add(t, pool, "a", "a1")
	batch(t, r)
	wantRow(t, pool, "a1", "pending", 0)
	if got := find(t, pool, "a1").Error; got != "partition has no leader" {
		t.Errorf("last_error = %q", got)
	}
	if got := batch(t, r); got != 0 {
		t.Error("claimed a postponed message straight away")
	}
}

// The worst moment to crash: Kafka has the message, but that isn't saved yet.
func TestCrashAfterPublishingSendsAgain(t *testing.T) {
	t.Parallel()
	pool, k := testdb.New(t), &fakeKafka{}
	add(t, pool, "a", "a1")
	k.onSend = func([]Message) {
		exec(t, pool, `
			SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE datname = current_database() AND state = 'idle in transaction'`)
	}
	r := newRelay(pool, k, settings())
	if _, err := r.publishBatch(context.Background()); err == nil {
		t.Fatal("batch succeeded, want the lost connection to fail it")
	}
	wantRow(t, pool, "a1", "pending", 0)

	k.onSend = nil
	batch(t, r)
	wantRow(t, pool, "a1", "published", 1)
	wantSent(t, k, "a1", "a1") // delivered twice, never lost
}

func TestSecondRelaySkipsClaimedMessagesAndTheirAggregates(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	add(t, pool, "a", "a1")
	add(t, pool, "a", "a2")
	add(t, pool, "b", "b1")

	sending, release := make(chan struct{}), make(chan struct{})
	slow := &fakeKafka{onSend: func([]Message) { close(sending); <-release }}
	s := settings()
	s.BatchSize = 1
	done := make(chan error, 1)
	go func() {
		_, err := newRelay(pool, slow, s).publishBatch(context.Background())
		done <- err
	}()
	<-sending // the first relay now holds a1

	second := &fakeKafka{}
	r := newRelay(pool, second, settings())
	batch(t, r)
	wantSent(t, second, "b1") // not a1, and not a2 ahead of it

	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	batch(t, r)
	wantSent(t, second, "b1", "a2")
}

func TestManyRelaysPublishOnceAndInOrder(t *testing.T) {
	t.Parallel()
	const aggregates, perAggregate, relays = 40, 15, 4
	pool, k := testdb.New(t), &fakeKafka{}
	exec(t, pool, `
		INSERT INTO outbox.messages (topic, aggregate_id, event_type, payload, content_type)
		SELECT 'orders', a, a || ':' || n, '{}', 'application/json'
		FROM generate_series(1, $1::int) n, generate_series(1, $2::int) a ORDER BY n, a`, perAggregate, aggregates)

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	s := settings()
	s.BatchSize = 7
	var wg sync.WaitGroup
	for range relays {
		wg.Go(func() { newRelay(pool, k, s).Run(ctx) })
	}
	eventually(t, "every message to be published", func() bool { return len(k.sent()) >= aggregates*perAggregate })
	stop()
	wg.Wait()

	next := map[string]int{}
	for _, name := range k.sent() {
		aggregate, _, _ := strings.Cut(name, ":")
		next[aggregate]++
		if want := fmt.Sprintf("%s:%d", aggregate, next[aggregate]); name != want {
			t.Fatalf("sent %s, want %s (duplicate or out of order)", name, want)
		}
	}
	if got := len(k.sent()); got != aggregates*perAggregate {
		t.Errorf("sent %d messages, want %d", got, aggregates*perAggregate)
	}
}

func TestRunResumesAfterOutage(t *testing.T) {
	t.Parallel()
	down := errors.New("connection refused")
	pool, k := testdb.New(t), &fakeKafka{pingErr: down, result: func(Message) error { return down }}
	add(t, pool, "a", "a1")
	ctx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { newRelay(pool, k, settings()).Run(ctx); close(stopped) }()

	time.Sleep(200 * time.Millisecond)
	wantSent(t, k)
	k.set(nil, nil)
	eventually(t, "the message to be published", func() bool { return len(k.sent()) == 1 })
	stop()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
	wantRow(t, pool, "a1", "published", 1)
}

func TestShutdownFinishesTheBatch(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	add(t, pool, "a", "a1")
	ctx, stop := context.WithCancel(context.Background())
	k := &fakeKafka{onSend: func([]Message) { stop() }}
	newRelay(pool, k, settings()).Run(ctx)
	wantRow(t, pool, "a1", "published", 1)
}

func TestAfterPublish(t *testing.T) {
	tests := []struct {
		action config.AfterPublish
		want   []string // left after publishing "new" and cleaning up
	}{
		{config.Keep, []string{"failed", "new", "old", "skipped"}},
		{config.Delete, []string{"failed", "old", "skipped"}},
		{config.DeleteAfter, []string{"failed", "new", "skipped"}},
	}
	for _, tt := range tests {
		t.Run(string(tt.action), func(t *testing.T) {
			t.Parallel()
			pool := testdb.New(t)
			for _, name := range []string{"old", "failed", "skipped", "new"} {
				add(t, pool, name, name)
			}
			exec(t, pool, `UPDATE outbox.messages SET created_at = now() - interval '1 year' WHERE event_type <> 'new'`)
			exec(t, pool, `UPDATE outbox.messages SET status = event_type WHERE event_type IN ('failed', 'skipped')`)
			exec(t, pool, `UPDATE outbox.messages SET status = 'published', published_at = now() - interval '8 days'
				WHERE event_type = 'old'`)

			s := settings()
			s.AfterPublish = tt.action
			r := newRelay(pool, &fakeKafka{}, s)
			ctx, stop := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			wg.Go(func() { r.Run(ctx) })
			left := func() []string {
				var names []string
				err := pool.QueryRow(context.Background(), `
					SELECT array_agg(event_type ORDER BY event_type) FROM outbox.messages`).Scan(&names)
				if err != nil {
					t.Fatal(err)
				}
				return names
			}
			eventually(t, "new to be handled", func() bool {
				var pending bool
				err := pool.QueryRow(context.Background(),
					`SELECT EXISTS (SELECT 1 FROM outbox.messages WHERE status = 'pending')`).Scan(&pending)
				return err == nil && !pending
			})
			time.Sleep(100 * time.Millisecond) // long enough for a wrong deletion to show
			stop()
			wg.Wait()
			if got := left(); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("left %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCleanupDeletesMoreThanOneBatch(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	const old = cleanupBatchSize*2 + 5
	exec(t, pool, `
		INSERT INTO outbox.messages (topic, aggregate_id, event_type, payload, content_type, status, published_at)
		SELECT 'orders', n, 'old', '{}', 'application/json', 'published', now() - interval '8 days'
		FROM generate_series(1, $1::int) n`, old)
	deleted, err := newRelay(pool, &fakeKafka{}, settings()).cleanup(context.Background())
	if err != nil || deleted != old {
		t.Errorf("deleted %d (%v), want %d", deleted, err, old)
	}
}

func TestRelayUsesTheConfiguredTable(t *testing.T) {
	t.Parallel()
	table := outbox.Table{Schema: "app", Name: "events"}
	pool := testdb.Empty(t)
	if err := table.Create(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"good", "bad", "unclear"} {
		exec(t, pool, `INSERT INTO app.events (topic, aggregate_id, event_type, payload, content_type)
			VALUES ('orders', $1, $1, '{}', 'application/json')`, name)
	}
	k := &fakeKafka{result: func(m Message) error {
		switch m.EventType {
		case "bad":
			return ErrRejected
		case "unclear":
			return errors.New("no leader")
		}
		return nil
	}}
	r := New(pool, k, table, settings(), slog.New(slog.DiscardHandler))
	if n := batch(t, r); n != 3 {
		t.Fatalf("claimed %d, want 3", n)
	}
	wantSent(t, k, "good")
	exec(t, pool, `UPDATE app.events SET published_at = now() - interval '8 days' WHERE status = 'published'`)
	if deleted, err := r.cleanup(context.Background()); err != nil || deleted != 1 {
		t.Errorf("cleanup deleted %d (%v), want 1", deleted, err)
	}
}

func TestBackoff(t *testing.T) {
	retry := config.Retry{InitialBackoff: time.Second, MaxBackoff: 10 * time.Second}
	for attempt, want := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 5: 10 * time.Second, 10_000: 10 * time.Second,
	} {
		if got := backoff(retry, attempt); got != want {
			t.Errorf("backoff after attempt %d = %v, want %v", attempt, got, want)
		}
	}
}

func TestErrorTextIsSafeToStore(t *testing.T) {
	got := errorText(errors.New("a\x00b\xff" + strings.Repeat("é", maxErrorLength)))
	if !strings.HasPrefix(got, "abé") || len(got) > maxErrorLength || strings.ToValidUTF8(got, "") != got {
		t.Errorf("got %d bytes starting %q", len(got), got[:10])
	}
}
