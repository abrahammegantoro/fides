// Package config loads the Fides config file.
package config

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/abrahammegantoro/fides/internal/outbox"
)

// DatabaseURLEnv overrides database_url, so the password can stay out of the file.
const DatabaseURLEnv = "FIDES_DATABASE_URL"

type Config struct {
	DatabaseURL string       `yaml:"database_url"`
	Outbox      outbox.Table `yaml:"outbox"`
	Kafka       Kafka        `yaml:"kafka"`
	Relay       Relay        `yaml:"relay"`
	Console     Console      `yaml:"console"`
	Protobuf    Protobuf     `yaml:"protobuf"`
}

type Protobuf struct {
	// DescriptorFiles are compiled .proto definitions, which let the console show
	// Protobuf payloads. In the file, paths are relative to the config file.
	DescriptorFiles []string `yaml:"descriptor_files"`
}

type Kafka struct {
	Brokers []string `yaml:"brokers"`
}

type Relay struct {
	// PollInterval is how long to wait before looking again when nothing is due.
	PollInterval time.Duration `yaml:"poll_interval"`
	BatchSize    int           `yaml:"batch_size"`
	// PublishTimeout is how long to wait for Kafka to accept a batch.
	PublishTimeout time.Duration `yaml:"publish_timeout"`
	OnFailure      OnFailure     `yaml:"on_failure"`
	Retry          Retry         `yaml:"retry"`
	AfterPublish   AfterPublish  `yaml:"after_publish"`
	// Retention is how long delete_after keeps published messages.
	Retention time.Duration `yaml:"retention"`
}

type Console struct {
	ListenAddr string `yaml:"listen_addr"`
	// AllowedHosts are the host names people may use to open the console. This
	// stops other websites from reading it through a visitor's browser.
	AllowedHosts []string `yaml:"allowed_hosts"`
	// UnhealthyAfter is how long a message may wait before it counts as delayed.
	UnhealthyAfter time.Duration `yaml:"unhealthy_after"`
	// AllowCreateTable lets the setup page create the outbox table itself. It is
	// meant for development; elsewhere, use your own migrations.
	AllowCreateTable bool `yaml:"allow_create_table"`
}

type Retry struct {
	MaxAttempts    int           `yaml:"max_attempts"`
	InitialBackoff time.Duration `yaml:"initial_backoff"`
	MaxBackoff     time.Duration `yaml:"max_backoff"`
}

// OnFailure says what a failed message does to later messages for its aggregate.
type OnFailure string

const (
	Block    OnFailure = "block"
	Continue OnFailure = "continue"
)

// AfterPublish says what happens to a message once Kafka has accepted it.
type AfterPublish string

const (
	Keep        AfterPublish = "keep"
	Delete      AfterPublish = "delete"
	DeleteAfter AfterPublish = "delete_after"
)

// Default returns the settings used for anything the file leaves out.
func Default() Config {
	return Config{
		Outbox: outbox.Default,
		Relay: Relay{
			PollInterval:   time.Second,
			BatchSize:      100,
			PublishTimeout: 10 * time.Second,
			OnFailure:      Block,
			Retry: Retry{
				MaxAttempts:    5,
				InitialBackoff: time.Second,
				MaxBackoff:     time.Minute,
			},
			AfterPublish: DeleteAfter,
			Retention:    7 * 24 * time.Hour,
		},
		Console: Console{
			ListenAddr:     "127.0.0.1:8090",
			AllowedHosts:   []string{"localhost", "127.0.0.1", "::1"},
			UnhealthyAfter: 5 * time.Minute,
		},
	}
}

// Load reads and checks the config file at path.
func Load(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer file.Close()

	cfg := Default()
	dec := yaml.NewDecoder(file)
	dec.KnownFields(true) // a misspelled setting is an error, not a silent default
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("read %s: %w", path, err)
	}
	if url := os.Getenv(DatabaseURLEnv); url != "" {
		cfg.DatabaseURL = url
	}
	for i, file := range cfg.Protobuf.DescriptorFiles {
		if !filepath.IsAbs(file) {
			cfg.Protobuf.DescriptorFiles[i] = filepath.Join(filepath.Dir(path), file)
		}
	}
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("invalid settings in %s:\n%w", path, err)
	}
	return cfg, nil
}

func (c Config) validate() error {
	var errs []error
	require := func(ok bool, message string) {
		if !ok {
			errs = append(errs, errors.New(message))
		}
	}
	r := c.Relay
	require(c.DatabaseURL != "", "database_url is required (or set "+DatabaseURLEnv+")")
	if err := c.Outbox.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("outbox: %w", err))
	}
	require(len(c.Kafka.Brokers) > 0, "kafka.brokers needs at least one address")
	require(r.PollInterval > 0, "relay.poll_interval must be above 0")
	require(r.BatchSize > 0, "relay.batch_size must be above 0")
	require(r.PublishTimeout > 0, "relay.publish_timeout must be above 0")
	require(r.OnFailure == Block || r.OnFailure == Continue, "relay.on_failure must be block or continue")
	require(r.Retry.MaxAttempts > 0, "relay.retry.max_attempts must be above 0")
	require(r.Retry.InitialBackoff > 0, "relay.retry.initial_backoff must be above 0")
	require(r.Retry.MaxBackoff >= r.Retry.InitialBackoff, "relay.retry.max_backoff must not be below initial_backoff")
	require(r.AfterPublish == Keep || r.AfterPublish == Delete || r.AfterPublish == DeleteAfter,
		"relay.after_publish must be keep, delete or delete_after")
	require(r.AfterPublish != DeleteAfter || r.Retention > 0, "relay.retention must be above 0")
	require(c.Console.ListenAddr != "", "console.listen_addr is required")
	require(len(c.Console.AllowedHosts) > 0, "console.allowed_hosts needs at least one host name")
	require(c.Console.UnhealthyAfter > 0, "console.unhealthy_after must be above 0")
	return errors.Join(errs...)
}
