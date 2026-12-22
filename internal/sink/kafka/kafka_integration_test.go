//go:build integration

package kafka

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/sian-io/datagen/internal/preset"
)

func TestKafkaSink_IntegrationRedpanda(t *testing.T) {
	broker := os.Getenv("KAFKA_BROKERS")
	if broker == "" {
		broker = "localhost:9092"
	}
	topic := fmt.Sprintf("datagen.integration.%d", time.Now().UnixNano())

	s, err := New(Options{
		Brokers:  []string{broker},
		Topic:    topic,
		KeyField: "device_id",
	})
	if err != nil {
		t.Fatalf("kafka.New: %v", err)
	}

	ts := time.Now().UTC()
	for i := range 10 {
		if err := s.Write(preset.Event{
			Preset:     "iot",
			EventID:    fmt.Sprintf("evt-%d", i),
			EventTime:  ts,
			IngestedAt: ts,
			Fields:     map[string]any{"device_id": fmt.Sprintf("dev-%04d", i+1)},
		}); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	got := 0
	for got < 10 {
		fetches := cl.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("PollFetches errors: %+v", errs)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if len(r.Key) == 0 {
				t.Error("expected non-empty partition key")
			}
			got++
		})
	}
	if got != 10 {
		t.Fatalf("expected 10 consumed records, got %d", got)
	}
}
