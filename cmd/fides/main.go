// Command fides is a transactional outbox relay and console for PostgreSQL and Kafka.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abrahammegantoro/fides/internal/config"
	"github.com/abrahammegantoro/fides/internal/console"
	"github.com/abrahammegantoro/fides/internal/kafka"
	"github.com/abrahammegantoro/fides/internal/outbox"
	"github.com/abrahammegantoro/fides/internal/protobuf"
	"github.com/abrahammegantoro/fides/internal/relay"
)

const usage = `Fides delivers events from a PostgreSQL outbox table to Kafka.

Usage:
  fides relay [-config fides.yaml]    Publish pending messages to Kafka
  fides console [-config fides.yaml]  Serve the web console
  fides schema [-schema outbox] [-table messages]
                                      Print the SQL that creates the outbox table
  fides help                          Show this help
`

var errUsage = errors.New("wrong usage")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	var err error
	switch command, rest := args[0], args[1:]; command {
	case "relay":
		err = runRelay(ctx, rest, stderr)
	case "console":
		err = runConsole(ctx, rest, stderr)
	case "schema":
		err = printSchema(rest, stdout, stderr)
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
	default:
		fmt.Fprintf(stderr, "fides: unknown command %q\n\n%s", command, usage)
		return 2
	}
	switch {
	case errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errUsage):
		return 2
	case err != nil:
		fmt.Fprintf(stderr, "fides: %v\n", err)
		return 1
	}
	return 0
}

func printSchema(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("fides schema", flag.ContinueOnError)
	flags.SetOutput(stderr)
	table := outbox.Default
	flags.StringVar(&table.Schema, "schema", table.Schema, "PostgreSQL schema name")
	flags.StringVar(&table.Name, "table", table.Name, "table name")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return err
	} else if err != nil {
		return errUsage
	}
	if err := table.Validate(); err != nil {
		return err
	}
	fmt.Fprint(stdout, table.CreateSQL())
	return nil
}

// loadConfig reads the flags shared by the relay and the console.
func loadConfig(command string, args []string, stderr io.Writer) (config.Config, error) {
	flags := flag.NewFlagSet("fides "+command, flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("config", "fides.yaml", "path to the config file")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return config.Config{}, err
	} else if err != nil {
		return config.Config{}, errUsage
	}
	if flags.NArg() > 0 {
		fmt.Fprintf(stderr, "fides %s: unexpected argument %q\n", command, flags.Arg(0))
		return config.Config{}, errUsage
	}
	return config.Load(*path)
}

func runConsole(ctx context.Context, args []string, stderr io.Writer) error {
	cfg, err := loadConfig("console", args, stderr)
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	decoder, err := protobuf.Load(cfg.Protobuf.DescriptorFiles)
	if err != nil {
		return err
	}

	log := slog.New(slog.NewTextHandler(stderr, nil))
	listener, err := net.Listen("tcp", cfg.Console.ListenAddr)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           console.New(pool, cfg, decoder, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	log.Info("console started", "addr", listener.Addr().String())

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = server.Shutdown(shutdownCtx)
	log.Info("console stopped")
	return err
}

func runRelay(ctx context.Context, args []string, stderr io.Writer) error {
	cfg, err := loadConfig("relay", args, stderr)
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	publisher, err := kafka.NewPublisher(cfg.Kafka.Brokers)
	if err != nil {
		return err
	}
	defer publisher.Close()

	log := slog.New(slog.NewTextHandler(stderr, nil))
	log.Info("relay started", "brokers", cfg.Kafka.Brokers, "on_failure", cfg.Relay.OnFailure,
		"max_attempts", cfg.Relay.Retry.MaxAttempts, "after_publish", cfg.Relay.AfterPublish)
	relay.New(pool, publisher, cfg.Outbox, cfg.Relay, log).Run(ctx)
	log.Info("relay stopped")
	return nil
}
