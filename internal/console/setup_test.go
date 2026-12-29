package console

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/abrahammegantoro/fides/internal/config"
	"github.com/abrahammegantoro/fides/internal/outbox"
	"github.com/abrahammegantoro/fides/internal/testdb"
)

func setupEmpty(t *testing.T, change ...func(*config.Config)) fixture {
	t.Helper()
	t.Parallel()
	pool := testdb.Empty(t)
	cfg := config.Default()
	for _, c := range change {
		c(&cfg)
	}
	return fixture{t, pool, store{pool, cfg.Outbox, true}, New(pool, cfg, decoder(t, cfg), slog.New(slog.DiscardHandler))}
}

func allowCreate(c *config.Config) { c.Console.AllowCreateTable = true }

func TestSetupFromNothing(t *testing.T) {
	f := setupEmpty(t)
	code, body := f.get("/")
	if code != 500 {
		t.Errorf("health without a table: status = %d", code)
	}
	wantContains(t, body, `href="/setup">Open Setup`)

	code, body = f.get("/setup")
	if code != 200 {
		t.Fatalf("status = %d", code)
	}
	wantContains(t, body, "outbox.messages doesn't exist yet", "CREATE TABLE outbox.messages (")
	wantMissing(t, body, "/setup/create", "Use this table")

	// Follow the page's advice: download the SQL and run it.
	_, sql := f.get("/setup/schema.sql?schema=outbox&table=messages")
	f.exec(sql)
	_, body = f.get("/setup")
	wantContains(t, body, "outbox.messages is ready")
	if code, _ := f.get("/"); code != 200 {
		t.Errorf("health after setup: status = %d", code)
	}
}

func TestSetupWithOtherNames(t *testing.T) {
	f := setupEmpty(t)
	_, body := f.get("/setup?schema=app&table=events")
	wantContains(t, body, "app.events doesn't exist yet", "CREATE TABLE app.events (", "Use this table", "schema: app", "table: events")
	code, _, header := f.do(getRequest("/setup/schema.sql?schema=app&table=events"))
	if code != 200 || header.Get("Content-Disposition") != `attachment; filename="create_events.sql"` {
		t.Errorf("download: status = %d, %q", code, header.Get("Content-Disposition"))
	}
	for _, path := range []string{"/setup", "/setup/schema.sql"} {
		code, body := f.get(path + "?schema=user&table=" + url.QueryEscape(`a";DROP TABLE x`))
		if code != 400 {
			t.Errorf("%s with bad names: status = %d", path, code)
		}
		wantContains(t, body, "reserved word", "lowercase letters")
		wantMissing(t, body, "CREATE TABLE")
	}
}

func TestSetupShowsProblemsAndFixes(t *testing.T) {
	f := setup(t)
	f.exec(`DROP INDEX outbox.messages_failed_idx`)
	_, body := f.get("/setup")
	wantContains(t, body, "works, but could be better", "1 thing to fix", "CREATE INDEX messages_failed_idx ON outbox.messages (seq)")
	f.exec(`ALTER TABLE outbox.messages DROP COLUMN headers`)
	_, body = f.get("/setup")
	wantContains(t, body, "Fides can't use outbox.messages yet", "no column headers")
}

func TestCreateTable(t *testing.T) {
	names := url.Values{"schema": {"app"}, "table": {"events"}}
	t.Run("off by default", func(t *testing.T) {
		f := setupEmpty(t)
		code, body := f.post("/setup/create", names)
		if code != 403 {
			t.Errorf("status = %d, want 403", code)
		}
		wantContains(t, body, "turned off", "app.events doesn't exist yet")
	})
	t.Run("allowed", func(t *testing.T) {
		f := setupEmpty(t, allowCreate)
		_, body := f.get("/setup?" + names.Encode())
		wantContains(t, body, "Create app.events")
		if code, _ := f.post("/setup/create", names); code != http.StatusSeeOther {
			t.Fatalf("status = %d", code)
		}
		_, body = f.get("/setup?done=created&" + names.Encode())
		wantContains(t, body, "app.events was created and is ready")
		wantMissing(t, body, `action="/setup/create"`)
		if code, _ := f.post("/setup/create", names); code != http.StatusConflict {
			t.Errorf("creating it twice: status = %d, want 409", code)
		}
		if code, _ := f.post("/setup/create", url.Values{"schema": {"app"}, "table": {"x y"}}); code != 400 {
			t.Errorf("bad name: status = %d, want 400", code)
		}
	})
	t.Run("not from other sites", func(t *testing.T) {
		f := setupEmpty(t, allowCreate)
		r := postRequest("/setup/create", names)
		r.Header.Set("Origin", "https://evil.example")
		r.Header.Set("Sec-Fetch-Site", "cross-site")
		if code, _, _ := f.do(r); code != 403 {
			t.Errorf("status = %d, want 403", code)
		}
	})
}

func TestConsoleUsesTheConfiguredTable(t *testing.T) {
	table := outbox.Table{Schema: "app", Name: "events"}
	f := setupEmpty(t, func(c *config.Config) { c.Outbox = table })
	if err := table.Create(context.Background(), f.pool); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for range 2 {
		var id string
		err := f.pool.QueryRow(context.Background(), `
			INSERT INTO app.events (topic, aggregate_id, event_type, payload, content_type, status, last_error)
			VALUES ('orders', gen_random_uuid(), 'Broken', '{}', 'application/json', 'failed', 'oops') RETURNING id::text`).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for _, path := range []string{"/", "/messages", "/messages?status=failed", "/messages/" + ids[0]} {
		code, body := f.get(path)
		if code != 200 {
			t.Errorf("%s: status = %d", path, code)
		}
		wantContains(t, body, "oops")
	}
	if code, _ := f.post("/messages/"+ids[0]+"/retry", nil); code != http.StatusSeeOther {
		t.Errorf("retry: status = %d", code)
	}
	if code, _ := f.post("/messages/"+ids[1]+"/skip", url.Values{"reason": {"x"}}); code != http.StatusSeeOther {
		t.Errorf("skip: status = %d", code)
	}
	_, body := f.get("/activity")
	wantContains(t, body, ids[0], ids[1])

	// With more than fits, the page says where the rest is.
	f.exec(`INSERT INTO app.events_actions (message_id, action, topic, aggregate_id, event_type)
		SELECT gen_random_uuid(), 'retry', 'orders', 'a', 'E' FROM generate_series(1, 200)`)
	_, body = f.get("/activity")
	wantContains(t, body, "Older ones are in app.events_actions.")
}

func TestProtobufPayloads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.binpb")
	data, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		protodesc.ToFileDescriptorProto(structpb.File_google_protobuf_struct_proto),
		protodesc.ToFileDescriptorProto(durationpb.File_google_protobuf_duration_proto),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	f := setup(t, func(c *config.Config) { c.Protobuf.DescriptorFiles = []string{path} })
	add := func(messageType string, m proto.Message, raw []byte) string {
		if m != nil {
			if raw, err = proto.Marshal(m); err != nil {
				t.Fatal(err)
			}
		}
		id := f.add("a", "E", "published", "")
		f.exec(`UPDATE outbox.messages SET content_type = 'application/x-protobuf', message_type = $2, payload = $3 WHERE id = $1`,
			id, messageType, raw)
		return id
	}
	const attack = "<script>alert(1)</script>"
	fields, err := structpb.NewStruct(map[string]any{"reason": attack})
	if err != nil {
		t.Fatal(err)
	}
	big := structpb.NewStringValue(strings.Repeat("x", 200_000))
	tests := []struct {
		name, id       string
		want, unwanted []string
	}{
		{"decoded", add("google.protobuf.Struct", fields, nil), []string{"&#34;reason&#34;: ", "Raw bytes"}, []string{attack, " open>"}},
		{"wrong bytes", add("google.protobuf.Struct", nil, []byte{0xff}), []string{"match the definition", " open>", "ff"}, nil},
		{"unknown type", add("shop.Order", nil, []byte{1}), []string{"include this message type"}, nil},
		{"empty", add("google.protobuf.Struct", nil, []byte{}), []string{"0 bytes", "{}"}, nil},
		{"long", add("google.protobuf.Value", big, nil), []string{"Showing the first 64 KB"}, []string{"too large to decode"}},
		{"too large", add("google.protobuf.Struct", nil, make([]byte, maxProtobuf+1)), []string{"too large to decode"}, nil},
	}
	for _, tt := range tests {
		code, body := f.get("/messages/" + tt.id)
		if code != 200 || len(body) > 100_000 {
			t.Errorf("%s: status = %d, %d bytes", tt.name, code, len(body))
		}
		t.Log(tt.name)
		wantContains(t, body, tt.want...)
		wantMissing(t, body, tt.unwanted...)
	}
}
