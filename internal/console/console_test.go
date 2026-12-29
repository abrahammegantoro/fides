package console

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abrahammegantoro/fides/internal/config"
	"github.com/abrahammegantoro/fides/internal/protobuf"
	"github.com/abrahammegantoro/fides/internal/testdb"
)

func decoder(t *testing.T, cfg config.Config) *protobuf.Decoder {
	t.Helper()
	d, err := protobuf.Load(cfg.Protobuf.DescriptorFiles)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

type fixture struct {
	t       *testing.T
	pool    *pgxpool.Pool
	store   store
	handler http.Handler
}

func setup(t *testing.T, change ...func(*config.Config)) fixture {
	t.Helper()
	t.Parallel()
	pool := testdb.New(t)
	cfg := config.Default()
	cfg.Kafka.Brokers = []string{"kafka:9092"}
	cfg.DatabaseURL = "postgres://user:hunter2@db/app"
	for _, c := range change {
		c(&cfg)
	}
	return fixture{t, pool, store{pool, cfg.Outbox, cfg.Relay.OnFailure == config.Block}, New(pool, cfg, decoder(t, cfg), slog.New(slog.DiscardHandler))}
}

func (f fixture) exec(sql string, args ...any) {
	f.t.Helper()
	if _, err := f.pool.Exec(context.Background(), sql, args...); err != nil {
		f.t.Fatal(err)
	}
}

// add inserts a message for aggregate and returns its ID. extra sets more columns.
func (f fixture) add(aggregate, eventType, status, extra string) string {
	f.t.Helper()
	publishedAt := "NULL"
	if status == "published" {
		publishedAt = "now()"
	}
	var id string
	err := f.pool.QueryRow(context.Background(), `
		INSERT INTO outbox.messages (topic, aggregate_id, event_type, payload, content_type, status, published_at)
		VALUES ('orders', $1, $2, '{"n":1}', 'application/json', $3, `+publishedAt+`) RETURNING id::text`,
		aggregate, eventType, status).Scan(&id)
	if err != nil {
		f.t.Fatal(err)
	}
	if extra != "" {
		f.exec(`UPDATE outbox.messages SET `+extra+` WHERE id = $1`, id)
	}
	return id
}

func (f fixture) status(id string) string {
	f.t.Helper()
	var status string
	if err := f.pool.QueryRow(context.Background(), `SELECT status FROM outbox.messages WHERE id = $1`, id).Scan(&status); err != nil {
		f.t.Fatal(err)
	}
	return status
}

func (f fixture) actionCount() int {
	f.t.Helper()
	var n int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox.messages_actions`).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

func (f fixture) do(r *http.Request) (code int, body string, header http.Header) {
	f.t.Helper()
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	data, _ := io.ReadAll(w.Body)
	return w.Code, string(data), w.Header()
}

func (f fixture) get(path string) (int, string) {
	f.t.Helper()
	code, body, _ := f.do(getRequest(path))
	return code, body
}

func getRequest(path string) *http.Request {
	return httptest.NewRequest("GET", "http://localhost:8090"+path, nil)
}

func postRequest(path string, form url.Values) *http.Request {
	r := httptest.NewRequest("POST", "http://localhost:8090"+path, strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r.Header.Set("Origin", "http://localhost:8090")
	r.Header.Set("Sec-Fetch-Site", "same-origin")
	return r
}

func (f fixture) post(path string, form url.Values) (int, string) {
	f.t.Helper()
	code, body, _ := f.do(postRequest(path, form))
	return code, body
}

func wantContains(t *testing.T, body string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(body, want) {
			t.Errorf("page does not contain %q", want)
		}
	}
}

func wantMissing(t *testing.T, body string, unwanted ...string) {
	t.Helper()
	for _, text := range unwanted {
		if strings.Contains(body, text) {
			t.Errorf("page contains %q", text)
		}
	}
}

func TestHealth(t *testing.T) {
	f := setup(t)
	f.add("a", "A1", "failed", "")
	f.add("a", "A2", "pending", "created_at = now() - interval '2 hours'")
	f.add("a", "A3", "pending", "")
	f.add("b", "B1", "pending", "created_at = now() - interval '1 minute'")
	f.add("c", "C1", "published", "")
	f.add("c", "C0", "published", "published_at = now() - interval '2 hours'")
	f.add("d", "D1", "skipped", "")

	h, err := f.store.health(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	h.OldestPending, h.OldestReady = h.OldestPending.Round(time.Minute), h.OldestReady.Round(time.Minute)
	want := health{Pending: 3, OldestPending: 2 * time.Hour, Blocked: 2, OldestReady: time.Minute, Failed: 1, PublishedLastHour: 1}
	if h != want {
		t.Errorf("got  %+v\nwant %+v", h, want)
	}

	// Only blocked messages have waited too long, so the relay isn't blamed.
	code, body := f.get("/")
	if code != 200 {
		t.Fatalf("status = %d", code)
	}
	wantContains(t, body, "1 message has failed", "2 messages are waiting behind it", "2 h")
	wantMissing(t, body, "Publishing is delayed", "Everything is getting through")

	f.exec(`UPDATE outbox.messages SET created_at = now() - interval '10 minutes' WHERE event_type = 'B1'`)
	_, body = f.get("/")
	wantContains(t, body, "Publishing is delayed", "ready for 10 min")
}

func TestRetryingAnOldMessageIsNotADelay(t *testing.T) {
	f := setup(t)
	id := f.add("a", "A1", "failed", "created_at = now() - interval '3 hours'")
	f.post("/messages/"+id+"/retry", nil)
	_, body := f.get("/")
	wantMissing(t, body, "Publishing is delayed")

	f.exec(`UPDATE outbox.messages_actions SET created_at = now() - interval '10 minutes'`)
	_, body = f.get("/")
	wantContains(t, body, "Publishing is delayed", "ready for 10 min")
}

func TestHealthyAndEmpty(t *testing.T) {
	f := setup(t)
	_, body := f.get("/")
	wantContains(t, body, "Everything is getting through", "No messages are waiting", "data-refresh")
	_, body = f.get("/messages")
	wantContains(t, body, "The outbox is empty")
	_, body = f.get("/activity")
	wantContains(t, body, "Nobody has retried or skipped")
}

func TestNothingIsBlockedWhenFailuresDontBlock(t *testing.T) {
	f := setup(t, func(c *config.Config) { c.Relay.OnFailure = config.Continue })
	f.add("a", "A1", "failed", "")
	id := f.add("a", "A2", "pending", "")
	if h, err := f.store.health(context.Background()); err != nil || h.Blocked != 0 {
		t.Errorf("blocked = %d (%v), want 0", h.Blocked, err)
	}
	_, body := f.get("/messages/" + id)
	wantMissing(t, body, "Waiting because")
}

func TestFailureGroups(t *testing.T) {
	f := setup(t)
	// The same problem with different sizes is one group.
	f.add("a", "Big", "failed", "last_error = 'too large (bytes=2097233)', next_attempt_at = now() - interval '1 day'")
	big := f.add("b", "Big", "failed", "last_error = 'too large (bytes=99)'")
	f.add("c", "Big", "failed", "last_error = 'unknown topic'")
	f.add("d", "Other", "failed", "last_error = 'too large (bytes=5)'")
	f.add("e", "NoError", "failed", "")

	groups, err := f.store.failureGroups(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 4 || groups[0].Count != 2 || groups[0].EventType != "Big" ||
		groups[0].Last.Sub(groups[0].First).Round(time.Hour) != 24*time.Hour {
		t.Fatalf("groups = %+v", groups)
	}

	// The link on the health page opens exactly that group.
	_, body := f.get("/")
	_, rest, _ := strings.Cut(body, `<td class="error"><a href="`)
	link, _, _ := strings.Cut(rest, `"`)
	code, body := f.get(strings.ReplaceAll(link, "&amp;", "&"))
	if code != 200 || strings.Count(body, `href="/messages/`) != 2 {
		t.Errorf("group link %s: status %d with %d messages, want 2", link, code, strings.Count(body, `href="/messages/`))
	}
	wantContains(t, body, big)
}

func TestSearch(t *testing.T) {
	f := setup(t)
	uuidAggregate := "33333333-3333-3333-3333-333333333333"
	first := f.add("a", "Created", "published", "created_at = '2026-01-01 10:00+00'")
	f.add("a", "Cancelled", "failed", "created_at = '2026-01-02 10:00+00'")
	f.add(uuidAggregate, "Created", "pending", "created_at = '2026-01-03 10:00+00', topic = 'other'")

	tests := []struct {
		query string
		want  int
	}{
		{"", 3},
		{"q=" + first, 1},
		{"q=" + strings.ToUpper(first), 1},
		{"q=" + uuidAggregate, 1},
		{"q=%20a%20", 2},
		{"q=nothing", 0},
		{"status=failed", 1},
		{"event_type=Created", 2},
		{"topic=other", 1},
		{"from=2026-01-02T10:00", 2},
		{"to=2026-01-02T10:00", 1},
		{"from=2026-01-02T00:00&to=2026-01-03T00:00", 1},
		{"event_type=Created&status=pending", 1},
		{"q=" + url.QueryEscape("' OR 1=1 --"), 0},
	}
	for _, tt := range tests {
		code, body := f.get("/messages?" + tt.query)
		if got := strings.Count(body, `href="/messages/`); code != 200 || got != tt.want {
			t.Errorf("?%s: status %d with %d messages, want %d", tt.query, code, got, tt.want)
		}
	}
	for _, query := range []string{"status=done", "from=yesterday", "before=x", "before=-1"} {
		if code, _ := f.get("/messages?" + query); code != 400 {
			t.Errorf("?%s: status = %d, want 400", query, code)
		}
	}
}

func TestPagesDontRepeatOrMissMessages(t *testing.T) {
	f := setup(t)
	const total = pageSize*2 + 7
	f.exec(`INSERT INTO outbox.messages (topic, aggregate_id, event_type, payload, content_type)
		SELECT 'orders', n, 'E', '{}', 'application/json' FROM generate_series(1, $1::int) n`, total)
	seen := map[string]bool{}
	path := "/messages?event_type=E"
	for pages := 1; ; pages++ {
		_, body := f.get(path)
		for _, part := range strings.Split(body, `href="/messages/`)[1:] {
			id, _, _ := strings.Cut(part, `"`)
			if seen[id] {
				t.Fatalf("message %s is on two pages", id)
			}
			seen[id] = true
		}
		before, _, more := strings.Cut(body, `">Older</a>`)
		if !more {
			if pages != 3 {
				t.Errorf("%d pages, want 3", pages)
			}
			break
		}
		path = strings.ReplaceAll(before[strings.LastIndex(before, `href="`)+6:], "&amp;", "&")
	}
	if len(seen) != total {
		t.Errorf("saw %d messages, want %d", len(seen), total)
	}
}

func TestMessagePage(t *testing.T) {
	f := setup(t)
	failed := f.add("a", "A1", "failed", `last_error = 'too large', attempts = 5, headers = '{"trace":"abc","n":2}'`)
	waiting := f.add("a", "A2", "pending", "")
	proto := f.add("b", "B1", "published", `payload = '\x00ff10', content_type = 'application/x-protobuf', message_type = 'orders.v1.B'`)
	broken := f.add("c", "C1", "published", `payload = '\x7b00ff'`)
	large := f.add("d", "D1", "published", `payload = convert_to('"' || repeat('x', 100000) || '"', 'UTF8')`)

	_, body := f.get("/messages/" + failed)
	wantContains(t, body, "too large", "Header: trace", "abc", "&#34;n&#34;: 1", "Retry message", "Skip message", "1 later message for this aggregate can then go through", waiting)
	wantMissing(t, body, "data-refresh") // would interrupt someone typing a reason

	_, body = f.get("/messages/" + waiting)
	wantContains(t, body, `Waiting because <a href="/messages/`+failed, "data-refresh")
	wantMissing(t, body, "Retry message")

	_, body = f.get("/messages/" + proto)
	wantContains(t, body, "orders.v1.B", "3 bytes", "00 ff 10")

	if code, _ := f.get("/messages/" + broken); code != 200 {
		t.Errorf("message with a broken payload: status = %d", code)
	}
	_, body = f.get("/messages/" + large)
	wantContains(t, body, "100,002 bytes", "Showing the first 64 KB")
	if len(body) > 80_000 {
		t.Errorf("page is %d bytes, want the payload cut short", len(body))
	}

	for _, id := range []string{"123", "00000000-0000-0000-0000-000000000000"} {
		if code, _ := f.get("/messages/" + id); code != 404 {
			t.Errorf("message %s: status = %d, want 404", id, code)
		}
	}
}

func TestContentIsEscaped(t *testing.T) {
	f := setup(t)
	const attack = `<script>alert(1)</script>`
	id := f.add(attack, attack, "failed", `last_error = '`+attack+`', topic = '`+attack+`', payload = convert_to('"`+attack+`"', 'UTF8'),
		headers = '{"`+attack+`": "`+attack+`"}'`)
	f.post("/messages/"+id+"/skip", url.Values{"reason": {attack}})
	for _, path := range []string{"/", "/messages", "/messages?q=" + url.QueryEscape(attack), "/messages/" + id, "/activity"} {
		_, body := f.get(path)
		wantMissing(t, body, "<script>alert")
	}
}

func TestRetry(t *testing.T) {
	f := setup(t)
	id := f.add("a", "A1", "failed", "attempts = 5, last_error = 'too large', next_attempt_at = now() + interval '1 day'")
	code, _, header := f.do(postRequest("/messages/"+id+"/retry", nil))
	if code != http.StatusSeeOther || header.Get("Location") != "/messages/"+id+"?done=retried" {
		t.Fatalf("status = %d to %q", code, header.Get("Location"))
	}
	var ready bool
	err := f.pool.QueryRow(context.Background(), `
		SELECT status = 'pending' AND attempts = 0 AND next_attempt_at <= now() FROM outbox.messages WHERE id = $1`, id).Scan(&ready)
	if err != nil || !ready {
		t.Errorf("message isn't ready for the relay (%v)", err)
	}
	_, body := f.get("/messages/" + id + "?done=retried")
	wantContains(t, body, "Retry requested", "Retried")
	_, body = f.get("/activity")
	wantContains(t, body, "Retried", "too large", id)
}

func TestRetryOutOfOrderNeedsConfirming(t *testing.T) {
	f := setup(t)
	id := f.add("a", "A1", "failed", "")
	f.add("a", "A2", "published", "")
	f.add("a", "A3", "published", "")

	_, body := f.get("/messages/" + id)
	wantContains(t, body, "2 later messages", `name="confirm"`)

	// The server checks too, not just the form.
	code, body := f.post("/messages/"+id+"/retry", nil)
	if code != http.StatusConflict || f.status(id) != "failed" || f.actionCount() != 0 {
		t.Errorf("status = %d, message %s, %d actions; want it refused", code, f.status(id), f.actionCount())
	}
	wantContains(t, body, "Nothing was changed")

	if code, _ := f.post("/messages/"+id+"/retry", url.Values{"confirm": {"yes"}}); code != http.StatusSeeOther || f.status(id) != "pending" {
		t.Errorf("confirmed: status = %d, message %s", code, f.status(id))
	}
}

func TestSkip(t *testing.T) {
	f := setup(t)
	id := f.add("a", "A1", "failed", "")
	for _, reason := range []string{"", "   ", strings.Repeat("é", maxReasonLength+1), strings.Repeat("x", maxFormBytes)} {
		if code, _ := f.post("/messages/"+id+"/skip", url.Values{"reason": {reason}}); code != 400 || f.status(id) != "failed" {
			t.Errorf("reason of %d bytes: status = %d, message %s; want it refused", len(reason), code, f.status(id))
		}
	}
	if code, _ := f.post("/messages/"+id+"/skip", url.Values{"reason": {"  test order  "}}); code != http.StatusSeeOther || f.status(id) != "skipped" {
		t.Fatalf("status = %d, message %s", code, f.status(id))
	}
	_, body := f.get("/activity")
	wantContains(t, body, "Skipped<small>test order</small>")
}

func TestOnlyFailedMessagesCanChange(t *testing.T) {
	f := setup(t)
	for _, status := range []string{"pending", "published", "skipped"} {
		id := f.add(status, "E", status, "")
		for _, action := range []string{"retry", "skip"} {
			code, _ := f.post("/messages/"+id+"/"+action, url.Values{"reason": {"x"}, "confirm": {"yes"}})
			if code != http.StatusConflict || f.status(id) != status {
				t.Errorf("%s a %s message: status = %d, now %s", action, status, code, f.status(id))
			}
		}
	}
	if code, _ := f.post("/messages/00000000-0000-0000-0000-000000000000/retry", nil); code != 404 {
		t.Errorf("unknown message: status = %d, want 404", code)
	}
	if n := f.actionCount(); n != 0 {
		t.Errorf("%d actions logged, want none", n)
	}
}

func TestSimultaneousActionsHappenOnce(t *testing.T) {
	f := setup(t)
	id := f.add("a", "A1", "failed", "")
	var wg sync.WaitGroup
	var mu sync.Mutex
	results := map[string]int{}
	for i := range 8 {
		wg.Go(func() {
			var err error
			if i%2 == 0 {
				err = f.store.retry(context.Background(), id, false)
			} else {
				err = f.store.skip(context.Background(), id, "x")
			}
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				results["done"]++
			case errors.Is(err, errNotFailed):
				results["refused"]++
			default:
				results[err.Error()]++
			}
		})
	}
	wg.Wait()
	if results["done"] != 1 || results["refused"] != 7 || f.actionCount() != 1 {
		t.Errorf("results = %v with %d logged, want 1 done and 7 refused", results, f.actionCount())
	}
}

func TestOtherSitesCannotUseTheConsole(t *testing.T) {
	f := setup(t)
	id := f.add("a", "A1", "failed", "")
	path := "/messages/" + id + "/skip"
	form := url.Values{"reason": {"x"}}

	crossSite := postRequest(path, form)
	crossSite.Header.Set("Origin", "https://evil.example")
	crossSite.Header.Set("Sec-Fetch-Site", "cross-site")
	oldBrowser := postRequest(path, form)
	oldBrowser.Header.Set("Origin", "https://evil.example")
	oldBrowser.Header.Del("Sec-Fetch-Site")
	rebound := postRequest(path, form) // evil.example pointed at this machine
	rebound.Host = "evil.example:8090"
	rebound.Header.Set("Origin", "http://evil.example:8090")
	for name, r := range map[string]*http.Request{"cross-site": crossSite, "old browser": oldBrowser, "rebound": rebound} {
		if code, _, _ := f.do(r); code != 403 || f.status(id) != "failed" {
			t.Errorf("%s: status = %d, message %s; want 403 and no change", name, code, f.status(id))
		}
	}
	if code, _ := f.get(path); code == 200 || f.status(id) != "failed" {
		t.Errorf("a plain link skipped the message (status %d)", code)
	}

	for host, want := range map[string]int{
		"localhost:8090": 200, "LOCALHOST": 200, "127.0.0.1:1": 200, "[::1]:8090": 200, "[::1]": 200,
		"evil.example": 403, "localhost.evil.example:8090": 403, "": 403,
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.Host = host
		if code, _, _ := f.do(r); code != want {
			t.Errorf("host %q: status = %d, want %d", host, code, want)
		}
	}
	_, _, header := f.do(httptest.NewRequest("GET", "http://localhost/", nil))
	if !strings.Contains(header.Get("Content-Security-Policy"), "frame-ancestors 'none'") {
		t.Error("pages can be framed by other sites")
	}
}

func TestSettingsHidesThePassword(t *testing.T) {
	f := setup(t)
	code, body := f.get("/settings")
	if code != 200 {
		t.Fatalf("status = %d", code)
	}
	wantContains(t, body, "kafka:9092", "7 days", "1s, doubling up to 1m0s")
	wantMissing(t, body, "hunter2")
}

func TestProblemsAreExplained(t *testing.T) {
	f := setup(t)
	if code, body := f.get("/nope"); code != 404 || !strings.Contains(body, "Page not found") {
		t.Errorf("unknown page: status = %d", code)
	}
	if code, _ := f.get("/static/style.css"); code != 200 {
		t.Errorf("stylesheet: status = %d", code)
	}
	if code, _ := f.get("/healthz"); code != 200 {
		t.Errorf("healthz: status = %d", code)
	}
	f.exec(`DROP TABLE outbox.messages`)
	code, body := f.get("/")
	if code != 500 {
		t.Errorf("missing table: status = %d", code)
	}
	wantContains(t, body, "isn&#39;t ready", `href="/setup"`)
}

func TestUnreachableDatabase(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), "postgres://x@127.0.0.1:1/x")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	f := fixture{t: t, handler: New(pool, config.Default(), decoder(t, config.Default()), slog.New(slog.DiscardHandler))}
	if code, body := f.get("/"); code != 503 || !strings.Contains(body, "reach PostgreSQL") {
		t.Errorf("status = %d", code)
	}
	if code, _ := f.get("/healthz"); code != 503 {
		t.Errorf("healthz: status = %d", code)
	}
}

func TestFormatting(t *testing.T) {
	for d, want := range map[time.Duration]string{
		0: "0 s", 59 * time.Second: "59 s", 90 * time.Second: "1 min", 2 * time.Hour: "2 h",
		125 * time.Minute: "2 h 5 min", 24 * time.Hour: "1 day", 80 * time.Hour: "3 days",
	} {
		if got := duration(d); got != want {
			t.Errorf("duration(%v) = %q, want %q", d, got, want)
		}
	}
	for n, want := range map[int]string{0: "0", 999: "999", 1000: "1,000", 1234567: "1,234,567"} {
		if got := number(n); got != want {
			t.Errorf("number(%d) = %q, want %q", n, got, want)
		}
	}
}
