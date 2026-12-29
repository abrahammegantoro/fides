// Package migrations holds the official SQL for the Fides outbox table.
package migrations

import _ "embed"

// CreateOutbox creates the outbox schema, table and indexes.
//
//go:embed 0001_create_outbox.sql
var CreateOutbox string
