package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/sian-io/datagen/internal/preset"
)

func TestParseS3URI(t *testing.T) {
	bucket, key, err := ParseS3URI("s3://raw-zone/iot/readings.parquet")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if bucket != "raw-zone" || key != "iot/readings.parquet" {
		t.Fatalf("got bucket=%q key=%q", bucket, key)
	}

	for _, bad := range []string{
		"",
		"http://bucket/key",
		"s3:///key",
		"s3://bucket",
		"s3://bucket/",
	} {
		if _, _, err := ParseS3URI(bad); err == nil {
			t.Fatalf("expected error for invalid URI %q, got nil", bad)
		}
	}
}

func TestS3Sink_PathStyleParquetUploadToMockServer(t *testing.T) {
	var mu sync.Mutex
	var gotMethod, gotPath string
	var gotBody []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotBody = body
		mu.Unlock()
		w.Header().Set("ETag", `"mock-etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s, err := New(context.Background(), Options{
		URI:         "s3://raw-zone/iot/readings.parquet",
		Endpoint:    srv.URL,
		Region:      "us-east-1",
		Format:      "parquet",
		Compression: "snappy",
		Preset:      "iot",
		AccessKey:   "testkey",
		SecretKey:   "testsecret",
	})
	if err != nil {
		t.Fatalf("s3.New: %v", err)
	}

	ts := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for i := range 20 {
		ev := preset.Event{
			Preset:     "iot",
			EventID:    fmt.Sprintf("evt-%02d", i),
			EventTime:  ts.Add(time.Duration(i) * time.Second),
			IngestedAt: ts.Add(time.Duration(i) * time.Second),
			Fields: map[string]any{
				"device_id":      fmt.Sprintf("dev-%04d", i+1),
				"sensor_type":    "hvac",
				"temperature_c":  22.5 + float64(i)*0.1,
				"humidity_pct":   50.0,
				"vibration_mm_s": 1.1,
				"battery_pct":    90.0,
			},
		}
		if err := s.Write(ev); err != nil {
			t.Fatalf("Write(%d): %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotMethod != http.MethodPut {
		t.Fatalf("expected PUT, got %q", gotMethod)
	}
	if gotPath != "/raw-zone/iot/readings.parquet" {
		t.Fatalf("expected path-style /raw-zone/iot/readings.parquet, got %q", gotPath)
	}

	reader := parquet.NewGenericReader[preset.IoTRecord](bytes.NewReader(gotBody))
	defer reader.Close()
	rows := make([]preset.IoTRecord, 20)
	n, err := reader.Read(rows)
	if err != nil && err != io.EOF {
		t.Fatalf("parquet read: %v", err)
	}
	if n != 20 {
		t.Fatalf("expected 20 parquet rows from uploaded body, got %d", n)
	}
	if s.BytesWritten() <= 0 {
		t.Fatalf("expected BytesWritten > 0, got %d", s.BytesWritten())
	}
}

type failingCloseSink struct {
	err error
}

func (f failingCloseSink) Write(preset.Event) error { return nil }
func (f failingCloseSink) Flush() error             { return nil }
func (f failingCloseSink) Close() error             { return f.err }

func TestS3Sink_CloseSkipsUploadOnStageCloseError(t *testing.T) {
	uploaded := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		uploaded = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s, err := New(context.Background(), Options{
		URI:       "s3://raw-zone/iot/bad.ndjson",
		Endpoint:  srv.URL,
		Region:    "us-east-1",
		Format:    "ndjson",
		Preset:    "iot",
		AccessKey: "k",
		SecretKey: "s",
	})
	if err != nil {
		t.Fatal(err)
	}
	s.stage = failingCloseSink{err: fmt.Errorf("stage close boom")}

	if err := s.Close(); err == nil {
		t.Fatal("expected error when stage.Close fails")
	}
	if uploaded {
		t.Fatal("expected PutObject to be skipped when stage.Close fails")
	}
}

func TestS3Sink_CloseUploadsEvenIfJobContextCanceled(t *testing.T) {
	uploaded := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		uploaded = true
		w.Header().Set("ETag", `"ok"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	s, err := New(ctx, Options{
		URI:       "s3://raw-zone/iot/stream.ndjson",
		Endpoint:  srv.URL,
		Region:    "us-east-1",
		Format:    "ndjson",
		Preset:    "iot",
		AccessKey: "k",
		SecretKey: "s",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(preset.Event{EventID: "e1", EventTime: time.Now(), IngestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := s.Close(); err != nil {
		t.Fatalf("expected Close upload to succeed after job ctx cancel, got %v", err)
	}
	if !uploaded {
		t.Fatal("expected PutObject to execute during graceful shutdown")
	}
}

func TestS3Sink_AbortRemovesTempFileWithoutUpload(t *testing.T) {
	uploaded := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		uploaded = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s, err := New(context.Background(), Options{
		URI:       "s3://raw-zone/iot/aborted.ndjson",
		Endpoint:  srv.URL,
		Region:    "us-east-1",
		Format:    "ndjson",
		Preset:    "iot",
		AccessKey: "k",
		SecretKey: "s",
	})
	if err != nil {
		t.Fatal(err)
	}
	tempPath := s.tempPath
	if err := s.Write(preset.Event{EventID: "e1", EventTime: time.Now(), IngestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := s.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if _, err := os.Stat(tempPath); !os.IsNotExist(err) {
		t.Fatalf("expected temp file %s to be removed on Abort, stat err=%v", tempPath, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close after Abort: %v", err)
	}
	if uploaded {
		t.Fatal("expected no PutObject upload after Abort")
	}
}
