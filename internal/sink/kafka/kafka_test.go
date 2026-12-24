package kafka

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

func startBlackholeTCP(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	})
	return ln.Addr().String()
}

func TestKafkaMarshalRecord_PartitionKeysAndMalformed(t *testing.T) {
	ts := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ev := preset.Event{
		Preset:     "iot",
		EventID:    "evt-99",
		EventTime:  ts,
		IngestedAt: ts,
		Fields: map[string]any{
			"device_id": "dev-0042",
			"user_id":   "user-00007",
		},
	}

	for _, tc := range []struct {
		field string
		want  string
	}{
		{"event_id", "evt-99"},
		{"device_id", "dev-0042"},
		{"user_id", "user-00007"},
	} {
		key, val, err := MarshalRecord(ev, tc.field)
		if err != nil {
			t.Fatalf("MarshalRecord(%s): %v", tc.field, err)
		}
		if string(key) != tc.want {
			t.Fatalf("field %s: got key=%q want %q", tc.field, string(key), tc.want)
		}
		var obj map[string]any
		if err := json.Unmarshal(val, &obj); err != nil {
			t.Fatalf("invalid JSON value: %v", err)
		}
	}

	bad := preset.Event{
		EventID:    "evt-bad",
		RawPayload: []byte("{broken"),
		Malformed:  true,
	}
	key, val, err := MarshalRecord(bad, "event_id")
	if err != nil {
		t.Fatalf("MarshalRecord malformed: %v", err)
	}
	if string(key) != "evt-bad" || string(val) != "{broken" {
		t.Fatalf("unexpected malformed record: key=%q val=%q", string(key), string(val))
	}
}

func TestKafkaSink_WriteFailsFastOnPriorProduceError(t *testing.T) {
	s := &KafkaSink{topic: "t", keyField: "event_id"}
	s.recordErr(errTestProduce)
	if err := s.Write(preset.Event{EventID: "e1"}); err != errTestProduce {
		t.Fatalf("expected Write to fail fast with %v, got %v", errTestProduce, err)
	}
}

func TestKafkaSink_WriteAndFlushHonorContextCancel(t *testing.T) {
	addr := startBlackholeTCP(t)
	ctx, cancel := context.WithCancel(context.Background())

	s, err := New(Options{
		Ctx:     ctx,
		Brokers: []string{addr},
		Topic:   "t",
	})
	if err != nil {
		t.Fatal(err)
	}
	s.flushTimeout = 2 * time.Second
	t.Cleanup(func() { _ = s.Close() })

	cancel()
	if err := s.Write(preset.Event{EventID: "e1"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from Write, got %v", err)
	}

	start := time.Now()
	if err := s.Flush(); err == nil {
		t.Fatal("expected error from Flush on canceled context")
	}
	if elapsed := time.Since(start); elapsed >= 250*time.Millisecond {
		t.Fatalf("Flush took %v on canceled context (expected < 250ms)", elapsed)
	}
}

func TestKafkaSink_CloseDoesNotDoubleWaitAfterFailedFlush(t *testing.T) {
	addr := startBlackholeTCP(t)
	s, err := New(Options{
		Brokers: []string{addr},
		Topic:   "t",
	})
	if err != nil {
		t.Fatal(err)
	}
	s.flushTimeout = 100 * time.Millisecond

	if err := s.Write(preset.Event{EventID: "e1"}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := s.Flush(); err == nil {
		t.Fatal("expected Flush to fail against blackhole broker")
	}

	start := time.Now()
	if err := s.Close(); err == nil {
		t.Fatal("expected Close to return flush error")
	}
	if elapsed := time.Since(start); elapsed >= 80*time.Millisecond {
		t.Fatalf("Close waited %v after failed Flush (expected < 80ms)", elapsed)
	}
}

func TestKafkaSink_ClosedReturnsErrClosedAndIdempotentClose(t *testing.T) {
	addr := startBlackholeTCP(t)
	s, err := New(Options{
		Brokers: []string{addr},
		Topic:   "t",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := s.Write(preset.Event{EventID: "e1"}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected os.ErrClosed from Write, got %v", err)
	}
	if err := s.Flush(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("expected os.ErrClosed from Flush, got %v", err)
	}
}

var errTestProduce = testErr("broker rejected")

type testErr string

func (e testErr) Error() string { return string(e) }
