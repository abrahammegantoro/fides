package outbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abrahammegantoro/fides/internal/testdb"
)

var ctx = context.Background()

func exec(t *testing.T, pool *pgxpool.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func check(t *testing.T, pool *pgxpool.Pool, table Table) Report {
	t.Helper()
	report, err := table.Check(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func TestValidate(t *testing.T) {
	for _, ok := range []Table{Default, {"public", "outbox_messages"}, {"_a", "order"}, {"a1", strings.Repeat("x", maxNameLength)}} {
		if err := ok.Validate(); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []Table{
		{"", "messages"}, {"outbox", ""}, {"outbox", "Messages"}, {"outbox", "1st"}, {"outbox", "a b"}, {"outbox", `a"b`},
		{"outbox", "a;DROP TABLE b"}, {"outbox", "a\n"}, {"out.box", "messages"}, {"user", "messages"}, {"pg_x", "messages"},
		{"outbox", strings.Repeat("x", maxNameLength+1)}, {"outböx", "messages"},
	} {
		if bad.Validate() == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestReservedWordsAreComplete(t *testing.T) {
	t.Parallel()
	rows, _ := testdb.Empty(t).Query(ctx, `SELECT word FROM pg_get_keywords() WHERE catcode IN ('R', 'T')`)
	words, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	for _, word := range words {
		if !slices.Contains(reservedWords, word) {
			t.Errorf("%q is missing", word)
		}
	}
}

func TestCreateWithDifferentNames(t *testing.T) {
	for _, table := range []Table{
		Default, {"public", "outbox_messages"}, {"outbox", "order"}, {"messages_x", "messages_y"},
		{strings.Repeat("s", maxNameLength), strings.Repeat("t", maxNameLength)},
	} {
		t.Run(table.String(), func(t *testing.T) {
			t.Parallel()
			pool := testdb.Empty(t)
			if report := check(t, pool, table); report.Exists || report.Works() {
				t.Error("found a table in an empty database")
			}
			if err := table.Create(ctx, pool); err != nil {
				t.Fatal(err)
			}
			if report := check(t, pool, table); !report.Works() || len(report.Problems) > 0 {
				t.Errorf("a new table has problems: %+v", report)
			}
			if err := table.Create(ctx, pool); !errors.Is(err, ErrExists) {
				t.Errorf("creating it again: %v", err)
			}
		})
	}
}

func TestTwoTablesCanShareASchema(t *testing.T) {
	t.Parallel()
	pool := testdb.Empty(t)
	for _, table := range []Table{{"app", "orders_outbox"}, {"app", "billing_outbox"}} {
		if err := table.Create(ctx, pool); err != nil {
			t.Fatalf("%s: %v", table, err)
		}
	}
}

func TestFailedCreateLeavesNothingBehind(t *testing.T) {
	t.Parallel()
	pool := testdb.Empty(t)
	exec(t, pool, `CREATE SCHEMA outbox; CREATE TABLE outbox.messages_actions (id int)`)
	if err := Default.Create(ctx, pool); !errors.Is(err, ErrExists) {
		t.Fatalf("error = %v, want ErrExists", err)
	}
	if check(t, pool, Default).Exists {
		t.Error("half of it was created")
	}
	// The connection must be usable again, not stuck in a failed transaction.
	for range 5 {
		exec(t, pool, `SELECT 1`)
	}
}

func TestCheckFindsProblems(t *testing.T) {
	tests := []struct {
		name, breakWith, want string
		serious, hasFix       bool
	}{
		{"missing column", `ALTER TABLE outbox.messages DROP COLUMN headers`, "no column headers (jsonb)", true, false},
		{"wrong type", `ALTER TABLE outbox.messages ALTER COLUMN attempts TYPE bigint`, "attempts is bigint. It should be integer", true, false},
		{"allows NULL", `ALTER TABLE outbox.messages ALTER COLUMN topic DROP NOT NULL`, "topic must not allow NULL", true, true},
		{"refuses NULL", `ALTER TABLE outbox.messages ALTER COLUMN last_error SET NOT NULL`, "last_error has to allow NULL", true, true},
		{"no default", `ALTER TABLE outbox.messages ALTER COLUMN status DROP DEFAULT`, "status has no default", true, false},
		{"no primary key", `ALTER TABLE outbox.messages DROP CONSTRAINT messages_pkey`, "id is not the primary key", true, false},
		{"no actions table", `DROP TABLE outbox.messages_actions`, "outbox.messages_actions is missing", true, false},
		{"unique index is not unique", `DROP INDEX outbox.messages_seq_idx; CREATE INDEX messages_seq_idx2 ON outbox.messages (seq)`,
			"message lists will be slow", false, true},
		{"index with another condition", `DROP INDEX outbox.messages_failed_idx; CREATE INDEX x ON outbox.messages (seq) WHERE status = 'skipped'`,
			"health page will be slow", false, true},
	}
	for _, index := range []string{"pending", "unfinished", "published", "aggregate", "seq", "failed", "actions_message"} {
		tests = append(tests, struct {
			name, breakWith, want string
			serious, hasFix       bool
		}{"no " + index + " index", "DROP INDEX outbox.messages_" + index + "_idx", "is missing an index", false, true})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pool := testdb.New(t)
			exec(t, pool, tt.breakWith)
			report := check(t, pool, Default)
			if len(report.Problems) != 1 {
				t.Fatalf("problems = %+v, want 1", report.Problems)
			}
			got := report.Problems[0]
			if !strings.Contains(got.Text, tt.want) || got.Serious != tt.serious || (got.Fix != "") != tt.hasFix || report.Works() == tt.serious {
				t.Errorf("got %+v", got)
			}
			if got.Fix == "" {
				return
			}
			// The suggested fix has to work.
			exec(t, pool, got.Fix)
			if after := check(t, pool, Default); len(after.Problems) > 0 {
				t.Errorf("after the fix: %+v", after.Problems)
			}
		})
	}
}

func TestCheckPermissions(t *testing.T) {
	t.Parallel()
	role := fmt.Sprintf("fides test %d", os.Getpid()) // needs quoting
	quoted := pgx.Identifier{role}.Sanitize()
	admin := testdb.Empty(t) // outlives the next database, so the role can be dropped
	exec(t, admin, "CREATE ROLE "+quoted)
	t.Cleanup(func() { exec(t, admin, "DROP ROLE "+quoted) })

	owner := testdb.New(t)
	cfg := owner.Config()
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE "+quoted)
		return err
	}
	limited, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(limited.Close)

	report := check(t, limited, Default)
	if report.Works() || len(report.Problems) != 6 { // schema, 3 on messages, 2 on actions
		t.Fatalf("problems = %+v, want 6", report.Problems)
	}
	for _, p := range report.Problems {
		exec(t, owner, p.Fix)
	}
	if report := check(t, limited, Default); len(report.Problems) > 0 {
		t.Errorf("after the grants: %+v", report.Problems)
	}
	// Without DELETE the console still works.
	exec(t, owner, "REVOKE DELETE ON outbox.messages FROM "+quoted)
	if report := check(t, limited, Default); !report.Works() || len(report.Problems) != 1 {
		t.Errorf("without DELETE: %+v", report)
	}
}

func TestSQLLeavesNoDefaultNames(t *testing.T) {
	sql := Table{"app", "events"}.CreateSQL()
	statements := regexp.MustCompile(`--.*`).ReplaceAllString(sql, "")
	for _, name := range []string{"outbox", "messages"} {
		if strings.Contains(statements, name) {
			t.Errorf("SQL still contains %q", name)
		}
	}
}
