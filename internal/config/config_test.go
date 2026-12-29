package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const minimal = "database_url: postgres://file\nkafka: {brokers: [localhost:9092]}\n"

func load(t *testing.T, yaml string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fides.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

func TestLoadUsesDefaults(t *testing.T) {
	t.Setenv(DatabaseURLEnv, "")
	got, err := load(t, minimal+"relay: {retry: {max_attempts: 9}, retention: 48h}\n")
	if err != nil {
		t.Fatal(err)
	}
	want := Default()
	want.DatabaseURL = "postgres://file"
	want.Kafka.Brokers = []string{"localhost:9092"}
	want.Relay.Retry.MaxAttempts = 9
	want.Relay.Retention = 48 * time.Hour
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

func TestExampleMatchesDefaults(t *testing.T) {
	t.Setenv(DatabaseURLEnv, "")
	got, err := Load("../../fides.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	want := Default()
	want.DatabaseURL, want.Kafka = got.DatabaseURL, got.Kafka
	if !reflect.DeepEqual(got, want) {
		t.Errorf("example settings = %+v\nwant the defaults %+v", got, want)
	}
}

func TestEnvironmentOverridesDatabaseURL(t *testing.T) {
	t.Setenv(DatabaseURLEnv, "postgres://env")
	got, err := load(t, minimal)
	if err != nil {
		t.Fatal(err)
	}
	if got.DatabaseURL != "postgres://env" {
		t.Errorf("DatabaseURL = %q, want the environment value", got.DatabaseURL)
	}
}

func TestDescriptorFilesAreRelativeToTheConfigFile(t *testing.T) {
	got, err := load(t, minimal+"protobuf: {descriptor_files: [events.binpb, /etc/other.binpb]}\n")
	if err != nil {
		t.Fatal(err)
	}
	files := got.Protobuf.DescriptorFiles
	if !filepath.IsAbs(files[0]) || filepath.Base(files[0]) != "events.binpb" || files[1] != "/etc/other.binpb" {
		t.Errorf("descriptor files = %v", files)
	}
}

func TestLoadRejects(t *testing.T) {
	t.Setenv(DatabaseURLEnv, "")
	tests := []struct{ name, yaml, want string }{
		{"empty file", "", "database_url is required"},
		{"unsafe table name", minimal + "outbox: {table: 'messages; DROP TABLE x'}", "outbox: table name"},
		{"no brokers", "database_url: x", "kafka.brokers"},
		{"misspelled setting", minimal + "relay: {batchsize: 5}", "batchsize"},
		{"bad on_failure", minimal + "relay: {on_failure: ignore}", "relay.on_failure"},
		{"bad after_publish", minimal + "relay: {after_publish: archive}", "relay.after_publish"},
		{"no attempts", minimal + "relay: {retry: {max_attempts: 0}}", "max_attempts"},
		{"backoff upside down", minimal + "relay: {retry: {initial_backoff: 5m}}", "max_backoff"},
		{"no allowed hosts", minimal + "console: {allowed_hosts: []}", "console.allowed_hosts"},
		{"no retention", minimal + "relay: {retention: 0s}", "relay.retention"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := load(t, tt.yaml)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want it to mention %q", err, tt.want)
			}
		})
	}
}
