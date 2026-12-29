// Package outbox knows the outbox table: its name, the SQL that creates it, and
// how to check that an existing one is right.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abrahammegantoro/fides/migrations"
)

// Table names the outbox table. The table that logs retries and skips has the
// same name with "_actions" added.
type Table struct {
	Schema string `yaml:"schema"`
	Name   string `yaml:"table"`
}

// Default is the name used in every SQL statement in this repository.
var Default = Table{Schema: "outbox", Name: "messages"}

// maxNameLength leaves room for the endings of index and constraint names,
// which PostgreSQL limits to 63 characters in all.
const maxNameLength = 30

var (
	namePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
	// defaultNames finds the default names in SQL. "messages_" starts the name of
	// each index and constraint.
	defaultNames = regexp.MustCompile(`outbox\.messages|SCHEMA IF NOT EXISTS outbox\b|\bmessages_`)

	ErrExists = errors.New("the table already exists")
)

// Validate only allows names that never need quoting, which also makes them
// safe to put into SQL.
func (t Table) Validate() error {
	var errs []error
	for _, n := range []struct{ what, name string }{{"schema", t.Schema}, {"table", t.Name}} {
		switch {
		case n.name == "":
			errs = append(errs, fmt.Errorf("%s name is required", n.what))
		case len(n.name) > maxNameLength:
			errs = append(errs, fmt.Errorf("%s name must be at most %d characters", n.what, maxNameLength))
		case !namePattern.MatchString(n.name):
			errs = append(errs, fmt.Errorf("%s name can only have lowercase letters, digits and underscores, and can't start with a digit", n.what))
		case n.what == "schema" && slices.Contains(reservedWords, n.name):
			errs = append(errs, fmt.Errorf("%q is a reserved word in PostgreSQL, so it can't be the schema name", n.name))
		case n.what == "schema" && strings.HasPrefix(n.name, "pg_"):
			errs = append(errs, errors.New("PostgreSQL keeps schema names that start with pg_ for itself"))
		}
	}
	return errors.Join(errs...)
}

func (t Table) String() string { return t.Schema + "." + t.Name }

// Actions is the name of the table that logs retries and skips.
func (t Table) Actions() string { return t.String() + "_actions" }

// SQL rewrites a statement written for the default names to use this table.
// The names must have passed Validate.
func (t Table) SQL(statement string) string {
	if t == Default {
		return statement
	}
	return defaultNames.ReplaceAllStringFunc(statement, func(found string) string {
		switch found {
		case "outbox.messages":
			return t.String()
		case "messages_":
			return t.Name + "_"
		}
		return "SCHEMA IF NOT EXISTS " + t.Schema
	})
}

// CreateSQL returns the SQL that creates the table.
func (t Table) CreateSQL() string {
	sql := t.SQL(migrations.CreateOutbox)
	if t.Schema == "public" { // always there, and creating it needs extra permission
		sql = strings.Replace(sql, "CREATE SCHEMA IF NOT EXISTS public;\n\n", "", 1)
	}
	return sql
}

// Create creates the table, all or nothing.
func (t Table) Create(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, "BEGIN;\n"+t.CreateSQL()+"\nCOMMIT;")
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P07" { // duplicate table
		return ErrExists
	}
	return err
}

// reservedWords are the PostgreSQL key words that can't be used as a schema name
// without quotes.
var reservedWords = strings.Fields(`
	all analyse analyze and any array as asc asymmetric authorization binary both case cast
	check collate collation column concurrently constraint create cross current_catalog
	current_date current_role current_schema current_time current_timestamp current_user
	default deferrable desc distinct do else end except false fetch for foreign freeze from
	full grant group having ilike in initially inner intersect into is isnull join lateral
	leading left like limit localtime localtimestamp natural not notnull null offset on only
	or order outer overlaps placing primary references returning right select session_user
	similar some symmetric system_user table tablesample then to trailing true union unique
	user using variadic verbose when where window with`)
