package http

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

type Options struct {
	Ctx       context.Context
	URL       string
	BatchSize int
	Timeout   time.Duration
	Headers   map[string]string
	Client    *stdhttp.Client
}

type HTTPSink struct {
	mu        sync.Mutex
	ctx       context.Context
	url       string
	batchSize int
	headers   map[string]string
	client    *stdhttp.Client
	buf       bytes.Buffer
	count     int
	bytes     atomic.Int64
	closed    bool
}

func New(opts Options) (*HTTPSink, error) {
	if opts.URL == "" {
		return nil, errors.New("http sink requires a URL")
	}
	ctx := opts.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	client := opts.Client
	if client == nil {
		timeout := opts.Timeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		client = &stdhttp.Client{Timeout: timeout}
	}
	headers := make(map[string]string, len(opts.Headers))
	for k, v := range opts.Headers {
		headers[k] = v
	}

	return &HTTPSink{
		ctx:       ctx,
		url:       opts.URL,
		batchSize: batchSize,
		headers:   headers,
		client:    client,
	}, nil
}

func (s *HTTPSink) Write(ev preset.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return os.ErrClosed
	}

	if len(ev.RawPayload) > 0 {
		s.buf.Write(ev.RawPayload)
	} else {
		if err := json.MarshalWrite(&s.buf, ev.FlatMap(), json.Deterministic(true)); err != nil {
			return err
		}
	}
	s.buf.WriteByte('\n')
	s.count++

	if s.count >= s.batchSize {
		return s.flushLocked()
	}
	return nil
}

func (s *HTTPSink) flushLocked() error {
	if s.count == 0 {
		return nil
	}
	payload := bytes.Clone(s.buf.Bytes())
	s.buf.Reset()
	s.count = 0

	req, err := stdhttp.NewRequestWithContext(s.ctx, stdhttp.MethodPost, s.url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	for k, v := range s.headers {
		req.Header.Set(k, v)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("http sink received status %d", resp.StatusCode)
	}
	s.bytes.Add(int64(len(payload)))
	return nil
}

func (s *HTTPSink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	return s.flushLocked()
}

func (s *HTTPSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	err := s.flushLocked()
	s.closed = true
	return err
}

func (s *HTTPSink) BytesWritten() int64 {
	return s.bytes.Load()
}
