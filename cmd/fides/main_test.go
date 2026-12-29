package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout string
		wantStderr string
	}{
		{"schema prints the table SQL", []string{"schema"}, 0, "CREATE TABLE outbox.messages", ""},
		{"schema with other names", []string{"schema", "-schema", "app", "-table", "events"}, 0, "CREATE TABLE app.events (", ""},
		{"schema with an unsafe name", []string{"schema", "-table", "a;b"}, 1, "", "table name"},
		{"help", []string{"help"}, 0, "Usage:", ""},
		{"no command", nil, 2, "", "Usage:"},
		{"relay with a missing config", []string{"relay", "-config", "nope.yaml"}, 1, "", "nope.yaml"},
		{"relay with an unknown flag", []string{"relay", "-nope"}, 2, "", "-nope"},
		{"relay with an extra argument", []string{"relay", "extra"}, 2, "", `"extra"`},
		{"relay help", []string{"relay", "-h"}, 0, "", "-config"},
		{"console with a missing config", []string{"console", "-config", "nope.yaml"}, 1, "", "nope.yaml"},
		{"unknown command", []string{"nope"}, 2, "", `unknown command "nope"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(context.Background(), tt.args, &stdout, &stderr); code != tt.wantCode {
				t.Errorf("exit code = %d, want %d", code, tt.wantCode)
			}
			check(t, "stdout", stdout.String(), tt.wantStdout)
			check(t, "stderr", stderr.String(), tt.wantStderr)
		})
	}
}

func check(t *testing.T, stream, got, want string) {
	t.Helper()
	if want == "" && got != "" {
		t.Errorf("%s = %q, want it empty", stream, got)
	}
	if !strings.Contains(got, want) {
		t.Errorf("%s = %q, want it to contain %q", stream, got, want)
	}
}
