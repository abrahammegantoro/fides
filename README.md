# Fides

Transactional outbox relay and console for PostgreSQL and Kafka.

Fides reliably delivers your application's events from PostgreSQL to Kafka using
the transactional outbox pattern. Its console shows what's pending, what failed,
and why, and lets you safely retry it.

Named after the Roman goddess of trust and good faith.

## Status

Early development. The outbox table, the relay and the console work.

- [x] Outbox table
- [x] Relay with retries and failure handling
- [x] Console: health, failures, message details, retry, skip
- [x] Setup page and Protobuf decoding

## Use the outbox table

Fides needs PostgreSQL 13 or later. The easiest way to start is the console's
**Setup** page (see [Run the console](#run-the-console)). It writes the SQL for
the schema and table names you choose. Once you've run it, the page checks the
table's columns, indexes and permissions, and suggests SQL for most problems.

You can also print the SQL here and add it to your application's own migrations:

```bash
go run ./cmd/fides schema > 0001_create_outbox.sql
```

For other names, add `-schema app -table events`, and set the same names under
`outbox` in the config file. A second table with `_actions` added to the name logs
retries and skips.

Then insert a message in the same transaction as your business data:

```sql
BEGIN;
INSERT INTO orders (...) VALUES (...);
INSERT INTO outbox.messages (topic, aggregate_id, event_type, payload, content_type)
VALUES ('orders', 'order-1', 'OrderCreated', convert_to('{"order_id":"order-1"}', 'UTF8'), 'application/json');
COMMIT;
```

`payload` holds bytes your application has already serialized. For Protobuf, set
`content_type` to `application/x-protobuf` and `message_type` to the full message
name. Leave `status` and the columns after it to Fides.

## Run the relay

Copy [fides.example.yaml](fides.example.yaml) to `fides.yaml` and edit it. The
example describes every setting. Then run:

```bash
go run ./cmd/fides relay
```

Or build a Docker image, which reads `/etc/fides/fides.yaml`:

```bash
docker build -t fides:dev .
```

Create your Kafka topics first: Fides treats a missing topic as an error. It
connects to Kafka without TLS or a login, which it doesn't support yet.

### What to expect

- **At least once.** If the relay stops after Kafka accepts a message but before
  that is saved, the message is sent again. Consumers must ignore repeats, using
  the `message_id` header.
- **In order per aggregate.** Messages with the same topic and `aggregate_id` are
  published one after another, even with several relays running. Lock the
  aggregate's row before inserting its message; otherwise two transactions can
  commit in a different order from the one they inserted in.
- **Rejected messages are retried, then marked `failed`.** Examples are a message
  that is too large or a missing topic. By default a failed message holds back
  later ones for its topic and aggregate. Set `on_failure: continue` to change that.
- **A Kafka outage doesn't use up attempts.** The relay pauses, checks again at
  least every 30 seconds, and carries on.
- **Published messages are deleted after 7 days** by default. Failed and skipped
  messages are never deleted.

Each record's key is `aggregate_id` and its value is `payload`, unchanged. The
headers are `message_id`, `event_type`, `content_type`, `message_type` for
Protobuf, and anything in the `headers` column.

An aggregate's messages go out one per batch, so a single aggregate with tens of
thousands of waiting messages is slow to drain.

## Run the console

It uses the same config file as the relay:

```bash
go run ./cmd/fides console
```

Then open http://localhost:8090.

- **Health** shows the longest wait, what is pending and failed, and failures
  grouped by cause. It updates itself every 5 seconds.
- **Messages** searches by message or aggregate ID, status, event type, topic and
  time. A message's page shows its payload, last error and the other messages for
  its aggregate.
- **Retry** makes a failed message pending again with a fresh set of attempts. If
  later messages for its aggregate are already published, you have to confirm
  sending it out of order.
- **Skip** gives up on a failed message, with a reason, and lets later messages
  for its aggregate through.
- **Activity** lists every retry and skip. The same record is in `outbox.messages_actions`.
- **Setup** writes the SQL for the outbox table and checks an existing one. In
  development, `allow_create_table: true` lets it create the table too.

**There is no login yet.** Anyone who can open the console can read payloads and
retry or skip messages, and the activity log can't say who did. It only listens on
this machine by default. If you change `listen_addr`, keep it on a private network
and add its host name to `allowed_hosts`.

### Show Protobuf payloads

The console needs your compiled `.proto` definitions. Make a descriptor file:

```bash
protoc --include_imports --descriptor_set_out=events.binpb events.proto
```

List it in the config file and restart the console:

```yaml
protobuf:
  descriptor_files:
    - events.binpb
```

A message is decoded by its `message_type`. Make the file again when your
definitions change; the console says when a message has fields it doesn't know.
Schema registries aren't supported, including payloads that start with a registry's
schema ID.

## Develop

You need Go and Docker. PostgreSQL runs on port 5433 and Kafka on 9092.

```bash
docker compose up -d --wait
go test ./...
```

`go test -short ./...` skips the tests that need PostgreSQL or Kafka. To test
against other servers, set `FIDES_TEST_DATABASE_URL`, whose user must be able to
create databases, and `FIDES_TEST_KAFKA_BROKERS`.
