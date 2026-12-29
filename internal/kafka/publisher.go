// Package kafka sends outbox messages to Kafka.
package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abrahammegantoro/fides/internal/relay"
)

// Headers Fides adds to every record.
const (
	HeaderMessageID   = "message_id"
	HeaderEventType   = "event_type"
	HeaderContentType = "content_type"
	HeaderMessageType = "message_type" // Protobuf only
)

// Rejections are errors that sending another message would not hit. Anything
// else is treated as a problem with Kafka and doesn't use up attempts.
var (
	topicRejections = []error{
		kerr.InvalidTopicException,
		kerr.UnknownTopicOrPartition,
		kerr.UnknownTopicID,
		kerr.TopicAuthorizationFailed,
	}
	// Kafka gives these to every record it received together with the bad one.
	groupRejections = []error{
		kerr.MessageTooLarge,
		kerr.RecordListTooLarge,
		kerr.CorruptMessage,
		kerr.InvalidRecord,
		kerr.InvalidTimestamp,
		kerr.UnsupportedForMessageFormat,
		kerr.PolicyViolation,
	}
)

type Publisher struct{ client *kgo.Client }

// NewPublisher does not connect yet, so Fides can start before Kafka does.
func NewPublisher(brokers []string) (*Publisher, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("fides"),
		kgo.RequiredAcks(kgo.AllISRAcks()), // idempotent by default
		// Lets the publish timeout end a send during an outage. The message may
		// then be sent twice, which at-least-once delivery already allows.
		kgo.AllowIdempotentProduceCancellation(),
		// Report a missing topic quickly instead of holding up the batch.
		kgo.UnknownTopicRetries(1),
		kgo.MetadataMinAge(250*time.Millisecond),
	)
	if err != nil {
		return nil, fmt.Errorf("set up Kafka client: %w", err)
	}
	return &Publisher{client}, nil
}

func (p *Publisher) Close() { p.client.Close() }

func (p *Publisher) Ping(ctx context.Context) error { return p.client.Ping(ctx) }

func (p *Publisher) Publish(ctx context.Context, messages []relay.Message) []error {
	results := p.send(ctx, messages)
	if len(messages) > 1 {
		// Send these again one at a time, so that only the bad ones are blamed.
		for i, err := range results {
			if isAny(err, groupRejections) {
				results[i] = p.send(ctx, messages[i:i+1])[0]
			}
		}
	}
	for i, err := range results {
		if isAny(err, topicRejections) || isAny(err, groupRejections) {
			results[i] = fmt.Errorf("%w: %w", relay.ErrRejected, err)
		}
	}
	return results
}

func (p *Publisher) send(ctx context.Context, messages []relay.Message) []error {
	results := make([]error, len(messages))
	var wg sync.WaitGroup
	wg.Add(len(messages))
	for i, m := range messages {
		p.client.Produce(ctx, record(m), func(_ *kgo.Record, err error) {
			defer wg.Done()
			results[i] = err
		})
	}
	wg.Wait()
	return results
}

func isAny(err error, targets []error) bool {
	return slices.ContainsFunc(targets, func(target error) bool { return errors.Is(err, target) })
}

func record(m relay.Message) *kgo.Record {
	headers := []kgo.RecordHeader{
		{Key: HeaderMessageID, Value: []byte(m.ID)},
		{Key: HeaderEventType, Value: []byte(m.EventType)},
		{Key: HeaderContentType, Value: []byte(m.ContentType)},
	}
	if m.MessageType != nil {
		headers = append(headers, kgo.RecordHeader{Key: HeaderMessageType, Value: []byte(*m.MessageType)})
	}
	for key, value := range m.Headers {
		switch key {
		case HeaderMessageID, HeaderEventType, HeaderContentType, HeaderMessageType:
			continue // Fides's own headers win
		}
		headers = append(headers, kgo.RecordHeader{Key: key, Value: headerValue(value)})
	}
	return &kgo.Record{
		Topic:   m.Topic,
		Key:     []byte(m.AggregateID),
		Value:   m.Payload,
		Headers: headers,
	}
}

// headerValue sends strings as they are and anything else as JSON.
func headerValue(value any) []byte {
	if s, ok := value.(string); ok {
		return []byte(s)
	}
	encoded, _ := json.Marshal(value) // value came from JSON, so this can't fail
	return encoded
}
