package http

import (
	"context"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

func TestHTTPSink_MicroBatchingHeadersAndPartialFlush(t *testing.T) {
	var mu sync.Mutex
	var batches []string
	var apiKeys []string

	srv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		batches = append(batches, string(body))
		apiKeys = append(apiKeys, r.Header.Get("X-Api-Key"))
		mu.Unlock()
		w.WriteHeader(stdhttp.StatusAccepted)
	}))
	defer srv.Close()

	s, err := New(Options{
		URL:       srv.URL,
		BatchSize: 2,
		Timeout:   2 * time.Second,
		Headers:   map[string]string{"X-Api-Key": "secret"},
	})
	if err != nil {
		t.Fatal(err)
	}

	ts := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for i := range 5 {
		ev := preset.Event{
			Preset:     "iot",
			EventID:    fmt.Sprintf("evt-%d", i),
			EventTime:  ts,
			IngestedAt: ts,
			Fields:     map[string]any{"device_id": "dev-0001"},
		}
		if err := s.Write(ev); err != nil {
			t.Fatalf("Write(%d): %v", i, err)
		}
	}

	mu.Lock()
	autoCount := len(batches)
	mu.Unlock()
	if autoCount != 2 {
		t.Fatalf("expected 2 automatic POST batches, got %d", autoCount)
	}

	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 3 {
		t.Fatalf("expected 3 total batches after Flush, got %d", len(batches))
	}
	for i, wantLines := range []int{2, 2, 1} {
		lines := strings.Split(strings.TrimSuffix(batches[i], "\n"), "\n")
		if len(lines) != wantLines {
			t.Fatalf("batch %d: expected %d lines, got %d", i, wantLines, len(lines))
		}
		if apiKeys[i] != "secret" {
			t.Fatalf("batch %d: expected X-Api-Key=secret, got %q", i, apiKeys[i])
		}
	}
	if s.BytesWritten() <= 0 {
		t.Fatalf("expected BytesWritten > 0, got %d", s.BytesWritten())
	}
}

func TestHTTPSink_Non2xxAndTimeoutErrors(t *testing.T) {
	t.Run("non-2xx status", func(t *testing.T) {
		srv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
			w.WriteHeader(stdhttp.StatusInternalServerError)
		}))
		defer srv.Close()

		s, err := New(Options{URL: srv.URL, BatchSize: 1, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		ev := preset.Event{EventID: "e1", EventTime: time.Now(), IngestedAt: time.Now()}
		if err := s.Write(ev); err == nil {
			t.Fatal("expected error on HTTP 500, got nil")
		}
	})

	t.Run("timeout", func(t *testing.T) {
		srv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, _ *stdhttp.Request) {
			time.Sleep(200 * time.Millisecond)
			w.WriteHeader(stdhttp.StatusOK)
		}))
		defer srv.Close()

		s, err := New(Options{URL: srv.URL, BatchSize: 1, Timeout: 40 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		ev := preset.Event{EventID: "e1", EventTime: time.Now(), IngestedAt: time.Now()}
		if err := s.Write(ev); err == nil {
			t.Fatal("expected timeout error, got nil")
		}
	})
}

func TestHTTPSink_ContextCancellationAbortsInFlightRequest(t *testing.T) {
	srv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	s, err := New(Options{
		Ctx:       ctx,
		URL:       srv.URL,
		BatchSize: 1,
		Timeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err = s.Write(preset.Event{EventID: "e1", EventTime: time.Now(), IngestedAt: time.Now()})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("Write took %v after cancel (expected < 500ms)", elapsed)
	}
}

func TestHTTPSink_ClosedReturnsErrClosed(t *testing.T) {
	s, err := New(Options{URL: "http://127.0.0.1:1"})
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
