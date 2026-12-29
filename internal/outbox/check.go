package outbox

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const oldestPostgreSQL = 130000 // the first version with gen_random_uuid() built in

// Problem is something wrong with an existing table.
type Problem struct {
	// Serious problems stop Fides from working. Others only make it slower or
	// matter with some settings.
	Serious bool
	Text    string
	Fix     string // SQL, if a single statement fixes it
}

// Report is the result of checking a table.
type Report struct {
	Exists   bool
	Problems []Problem
}

// Works reports whether Fides can use the table.
func (r Report) Works() bool {
	return r.Exists && !slices.ContainsFunc(r.Problems, func(p Problem) bool { return p.Serious })
}

type column struct {
	Name       string
	Type       string
	NotNull    bool
	HasDefault bool
}

type index struct {
	Unique    bool
	Columns   []string
	Predicate string
}

type expected struct {
	name    string
	columns []column
	indexes []expectedIndex
}

type expectedIndex struct {
	index
	name string // empty for the primary key
	sql  string // the part after the table name
	why  string
}

func (t Table) expected() []expected {
	return []expected{
		{
			name: t.Name,
			columns: []column{
				{"id", "uuid", true, true},
				{"seq", "bigint", true, true},
				{"topic", "text", true, false},
				{"aggregate_id", "text", true, false},
				{"event_type", "text", true, false},
				{"payload", "bytea", true, false},
				{"content_type", "text", true, false},
				{"message_type", "text", false, false},
				{"headers", "jsonb", true, true},
				{"status", "text", true, true},
				{"attempts", "integer", true, true},
				{"next_attempt_at", "timestamp with time zone", true, true},
				{"last_error", "text", false, false},
				{"created_at", "timestamp with time zone", true, true},
				{"published_at", "timestamp with time zone", false, false},
			},
			indexes: []expectedIndex{
				{index: index{true, []string{"id"}, ""}},
				{index{false, []string{"seq"}, "(status = 'pending'::text)"},
					"pending_idx", "(seq) WHERE status = 'pending'", "publishing will be slow"},
				{index{false, []string{"topic", "aggregate_id", "seq"}, "(status = ANY (ARRAY['pending'::text, 'failed'::text]))"},
					"unfinished_idx", "(topic, aggregate_id, seq) WHERE status IN ('pending', 'failed')", "publishing will be slow"},
				{index{false, []string{"published_at"}, "(status = 'published'::text)"},
					"published_idx", "(published_at) WHERE status = 'published'", "deleting old messages will be slow"},
				{index{false, []string{"aggregate_id", "seq"}, ""},
					"aggregate_idx", "(aggregate_id, seq)", "message pages will be slow"},
				{index{true, []string{"seq"}, ""},
					"seq_idx", "(seq)", "message lists will be slow"},
				{index{false, []string{"seq"}, "(status = 'failed'::text)"},
					"failed_idx", "(seq) WHERE status = 'failed'", "the health page will be slow"},
			},
		},
		{
			name: t.Name + "_actions",
			columns: []column{
				{"id", "bigint", true, true},
				{"message_id", "uuid", true, false},
				{"action", "text", true, false},
				{"reason", "text", false, false},
				{"topic", "text", true, false},
				{"aggregate_id", "text", true, false},
				{"event_type", "text", true, false},
				{"last_error", "text", false, false},
				{"created_at", "timestamp with time zone", true, true},
			},
			indexes: []expectedIndex{
				{index: index{true, []string{"id"}, ""}},
				{index{false, []string{"message_id"}, ""}, "message_idx", "(message_id)", "message pages will be slow"},
			},
		},
	}
}

// Check compares the table in the database with the one CreateSQL creates. It
// looks at columns, indexes and the permissions of the current user.
func (t Table) Check(ctx context.Context, pool *pgxpool.Pool) (Report, error) {
	var report Report
	add := func(serious bool, fix, format string, args ...any) {
		report.Problems = append(report.Problems, Problem{serious, fmt.Sprintf(format, args...), fix})
	}

	var version int
	var user string
	var canUseSchema *bool // nil when there is no such schema
	err := pool.QueryRow(ctx, `
		SELECT current_setting('server_version_num')::int, current_user,
			(SELECT has_schema_privilege(oid, 'USAGE') FROM pg_namespace WHERE nspname = $1)`,
		t.Schema).Scan(&version, &user, &canUseSchema)
	if err != nil {
		return report, err
	}
	if version < oldestPostgreSQL {
		add(true, "", "Fides needs PostgreSQL 13 or later. This is version %d.", version/10000)
	}
	if canUseSchema != nil && !*canUseSchema {
		add(true, fmt.Sprintf("GRANT USAGE ON SCHEMA %s TO %s;", t.Schema, pgx.Identifier{user}.Sanitize()),
			"The database user %s can't use the schema %s.", user, t.Schema)
	}

	for i, want := range t.expected() {
		full := t.Schema + "." + want.name
		var oid uint32
		err := pool.QueryRow(ctx, `
			SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')`, t.Schema, want.name).Scan(&oid)
		if errors.Is(err, pgx.ErrNoRows) {
			if i == 0 {
				return report, nil
			}
			add(true, "", "The table %s is missing. Copy its part of the SQL below.", full)
			continue
		}
		if err != nil {
			return report, err
		}
		if i == 0 {
			report.Exists = true
		}
		if err := checkColumns(ctx, pool, oid, full, want, add); err != nil {
			return report, err
		}
		if err := checkIndexes(ctx, pool, oid, full, want, add); err != nil {
			return report, err
		}

		// What the console does, then what the relay does. The relay may use
		// another user, so a missing DELETE isn't necessarily a problem.
		needed := map[string]bool{"SELECT": true, "UPDATE": true, "DELETE": false}
		if i == 1 {
			needed = map[string]bool{"SELECT": true, "INSERT": true}
		}
		for _, privilege := range []string{"SELECT", "INSERT", "UPDATE", "DELETE"} {
			serious, isNeeded := needed[privilege]
			if !isNeeded {
				continue
			}
			var allowed bool
			if err := pool.QueryRow(ctx, `SELECT has_table_privilege($1::oid, $2)`, oid, privilege).Scan(&allowed); err != nil {
				return report, err
			}
			if !allowed {
				note := ""
				if !serious {
					note = " The relay needs this to delete published messages, unless after_publish is keep."
				}
				add(serious, fmt.Sprintf("GRANT %s ON %s TO %s;", privilege, full, pgx.Identifier{user}.Sanitize()),
					"The database user %s doesn't have %s permission on %s.%s", user, privilege, full, note)
			}
		}
	}
	return report, nil
}

type addFunc func(serious bool, fix, format string, args ...any)

func checkColumns(ctx context.Context, pool *pgxpool.Pool, oid uint32, table string, want expected, add addFunc) error {
	rows, _ := pool.Query(ctx, `
		SELECT attname::text, format_type(atttypid, atttypmod), attnotnull, atthasdef OR attidentity <> ''
		FROM pg_attribute WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped`, oid)
	found, err := pgx.CollectRows(rows, pgx.RowToStructByPos[column])
	if err != nil {
		return err
	}
	for _, w := range want.columns {
		i := slices.IndexFunc(found, func(c column) bool { return c.Name == w.Name })
		if i < 0 {
			add(true, "", "%s has no column %s (%s).", table, w.Name, w.Type)
			continue
		}
		switch got := found[i]; {
		case got.Type != w.Type:
			add(true, "", "%s.%s is %s. It should be %s.", table, w.Name, got.Type, w.Type)
		case got.NotNull && !w.NotNull:
			add(true, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL;", table, w.Name),
				"%s.%s has to allow NULL.", table, w.Name)
		case !got.NotNull && w.NotNull:
			add(true, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET NOT NULL;", table, w.Name),
				"%s.%s must not allow NULL.", table, w.Name)
		case !got.HasDefault && w.HasDefault:
			add(true, "", "%s.%s has no default value.", table, w.Name)
		}
	}
	return nil
}

func checkIndexes(ctx context.Context, pool *pgxpool.Pool, oid uint32, table string, want expected, add addFunc) error {
	rows, _ := pool.Query(ctx, `
		SELECT indisunique,
			ARRAY(SELECT pg_get_indexdef(indexrelid, k, true) FROM generate_series(1, indnkeyatts) k ORDER BY k),
			coalesce(pg_get_expr(indpred, indrelid), '')
		FROM pg_index WHERE indrelid = $1 AND indisvalid`, oid)
	found, err := pgx.CollectRows(rows, pgx.RowToStructByPos[index])
	if err != nil {
		return err
	}
	for _, w := range want.indexes {
		ok := slices.ContainsFunc(found, func(got index) bool {
			return (got.Unique || !w.Unique) && slices.Equal(got.Columns, w.Columns) && got.Predicate == w.Predicate
		})
		switch {
		case ok:
		case w.name == "":
			add(true, "", "%s.%s is not the primary key.", table, w.Columns[0])
		default:
			unique := ""
			if w.Unique {
				unique = "UNIQUE "
			}
			add(false, fmt.Sprintf("CREATE %sINDEX %s_%s ON %s %s;", unique, want.name, w.name, table, w.sql),
				"%s is missing an index, so %s.", table, w.why)
		}
	}
	return nil
}
