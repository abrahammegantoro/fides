package kafka

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abrahammegantoro/fides/internal/relay"
)

func brokers() []string {
	if b := os.Getenv("FIDES_TEST_KAFKA_BROKERS"); b != "" {
		return strings.Split(b, ",")
	}
	return []string{"localhost:9092"}
}

func newPublisher(t *testing.T, brokers []string) *Publisher {
	t.Helper()
	p, err := NewPublisher(brokers)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func newTopic(t *testing.T, configs map[string]*string) string {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Kafka")
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers()...))
	if err != nil {
		t.Fatal(err)
	}
	admin := kadm.NewClient(client)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	topic := fmt.Sprintf("fides-test-%d", time.Now().UnixNano())
	if _, err := admin.CreateTopic(ctx, 3, 1, configs, topic); err != nil {
		t.Fatalf("create topic (start Kafka with: docker compose up -d --wait): %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.DeleteTopic(context.Background(), topic); err != nil {
			t.Errorf("delete topic: %v", err)
		}
		client.Close()
	})
	return topic
}

func message(topic, aggregateID string, payload []byte) relay.Message {
	return relay.Message{
		ID: "id-" + aggregateID, Topic: topic, AggregateID: aggregateID,
		EventType: "OrderCreated", ContentType: "application/json", Payload: payload,
	}
}

func TestPublishSendsKeyPayloadAndHeaders(t *testing.T) {
	topic := newTopic(t, nil)
	messageType := "orders.v1.OrderCancelled"
	m := message(topic, "order-1", []byte{0x00, 0xff})
	m.MessageType = &messageType
	m.Headers = map[string]any{"trace": "abc", "retries": 2.0, HeaderMessageID: "forged"}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := newPublisher(t, brokers()).Publish(ctx, []relay.Message{m})[0]; err != nil {
		t.Fatal(err)
	}

	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers()...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	records := consumer.PollFetches(ctx).Records()
	if len(records) != 1 {
		t.Fatalf("consumed %d records, want 1", len(records))
	}
	if r := records[0]; string(r.Key) != "order-1" || !bytes.Equal(r.Value, m.Payload) {
		t.Errorf("key=%q value=%x", r.Key, r.Value)
	}
	got := map[string]string{}
	for _, h := range records[0].Headers {
		if _, twice := got[h.Key]; twice {
			t.Errorf("header %s sent twice", h.Key)
		}
		got[h.Key] = string(h.Value)
	}
	want := map[string]string{
		"message_id": "id-order-1", "event_type": "OrderCreated", "content_type": "application/json",
		"message_type": messageType, "trace": "abc", "retries": "2",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("headers = %v, want %v", got, want)
	}
}

// Bad messages must be blamed on the message, quickly, and not affect the rest.
func TestPublishRejections(t *testing.T) {
	topic := newTopic(t, nil)
	tooLarge := make([]byte, 2<<20)
	rand.Read(tooLarge) // random, so compression can't shrink it
	messages := []relay.Message{
		message(topic, "good", []byte("{}")),
		message(topic, "too-large", tooLarge),
		message(topic+"-missing", "missing-topic", []byte("{}")),
		message("not a topic!", "invalid-topic", []byte("{}")),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	results := newPublisher(t, brokers()).Publish(ctx, messages)
	t.Logf("took %v", time.Since(start))
	for i, err := range results {
		t.Logf("%s: %v", messages[i].AggregateID, err)
	}
	if results[0] != nil {
		t.Errorf("good message: %v", results[0])
	}
	for i, err := range results[1:] {
		if !errors.Is(err, relay.ErrRejected) {
			t.Errorf("%s: error = %v, want a rejection", messages[i+1].AggregateID, err)
		}
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("took %v, which would hold up the batch", took)
	}
}

// Kafka rejects a whole group of records when one is too large for the topic.
func TestBadMessageDoesNotFailItsNeighbours(t *testing.T) {
	limit := "1000"
	topic := newTopic(t, map[string]*string{"max.message.bytes": &limit})
	big := make([]byte, 5000)
	rand.Read(big)
	messages := []relay.Message{message(topic, "big", big)}
	for i := range 30 {
		messages = append(messages, message(topic, fmt.Sprintf("small-%d", i), []byte("{}")))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := newPublisher(t, brokers()).Publish(ctx, messages)
	if !errors.Is(results[0], relay.ErrRejected) {
		t.Errorf("big: error = %v, want a rejection", results[0])
	}
	for i, err := range results[1:] {
		if err != nil {
			t.Errorf("%s: %v", messages[i+1].AggregateID, err)
		}
	}
}

func TestUnreachableKafkaIsNotARejection(t *testing.T) {
	p := newPublisher(t, []string{"127.0.0.1:1"})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	err := p.Publish(ctx, []relay.Message{message("orders", "a", nil)})[0]
	if err == nil || errors.Is(err, relay.ErrRejected) {
		t.Errorf("error = %v, want one that isn't a rejection", err)
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("took %v, want it to stop at the timeout", took)
	}
	pingCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if p.Ping(pingCtx) == nil {
		t.Error("ping succeeded")
	}
}
