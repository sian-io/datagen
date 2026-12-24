package kafka

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/sian-io/datagen/internal/preset"
)

type Options struct {
	Ctx      context.Context
	Brokers  []string
	Topic    string
	KeyField string
}

type KafkaSink struct {
	ctx          context.Context
	client       *kgo.Client
	topic        string
	keyField     string
	flushTimeout time.Duration
	bytes        atomic.Int64

	errMu    sync.Mutex
	firstErr error
	flushed  bool
	closed   bool
}

func MarshalRecord(ev preset.Event, keyField string) (key, value []byte, err error) {
	if keyField == "" {
		keyField = "event_id"
	}
	if k := ev.KeyValue(keyField); k != "" {
		key = []byte(k)
	}
	if len(ev.RawPayload) > 0 {
		return key, ev.RawPayload, nil
	}
	val, err := json.Marshal(ev, json.Deterministic(true))
	if err != nil {
		return nil, nil, err
	}
	return key, val, nil
}

func New(opts Options) (*KafkaSink, error) {
	if len(opts.Brokers) == 0 {
		return nil, errors.New("kafka sink requires at least one broker")
	}
	if opts.Topic == "" {
		return nil, errors.New("kafka sink requires a topic")
	}
	keyField := opts.KeyField
	if keyField == "" {
		keyField = "event_id"
	}
	ctx := opts.Ctx
	if ctx == nil {
		ctx = context.Background()
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(opts.Brokers...),
		kgo.DefaultProduceTopic(opts.Topic),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	return &KafkaSink{
		ctx:          ctx,
		client:       cl,
		topic:        opts.Topic,
		keyField:     keyField,
		flushTimeout: DefaultFlushTimeout,
	}, nil
}

func (s *KafkaSink) recordErr(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.errMu.Unlock()
}

func (s *KafkaSink) popErr() error {
	s.errMu.Lock()
	err := s.firstErr
	s.errMu.Unlock()
	return err
}

const DefaultFlushTimeout = 30 * time.Second

func (s *KafkaSink) effectiveContext() context.Context {
	if s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

func (s *KafkaSink) effectiveFlushTimeout() time.Duration {
	if s.flushTimeout <= 0 {
		return DefaultFlushTimeout
	}
	return s.flushTimeout
}

func (s *KafkaSink) Write(ev preset.Event) error {
	if s.closed {
		return os.ErrClosed
	}
	ctx := s.effectiveContext()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.popErr(); err != nil {
		return err
	}
	key, val, err := MarshalRecord(ev, s.keyField)
	if err != nil {
		return err
	}
	rec := &kgo.Record{
		Topic: s.topic,
		Key:   key,
		Value: val,
	}
	s.flushed = false
	s.client.Produce(ctx, rec, func(r *kgo.Record, err error) {
		if err != nil {
			s.recordErr(err)
			return
		}
		s.bytes.Add(int64(len(r.Key) + len(r.Value)))
	})
	return nil
}

func (s *KafkaSink) Flush() error {
	if s.closed {
		return os.ErrClosed
	}
	s.flushed = true
	baseCtx := s.effectiveContext()
	if err := baseCtx.Err(); err != nil {
		s.recordErr(err)
		return s.popErr()
	}
	ctx, cancel := context.WithTimeout(baseCtx, s.effectiveFlushTimeout())
	defer cancel()
	if err := s.client.Flush(ctx); err != nil {
		s.recordErr(err)
	}
	return s.popErr()
}

func (s *KafkaSink) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	baseCtx := s.effectiveContext()
	if !s.flushed && s.popErr() == nil && baseCtx.Err() == nil {
		ctx, cancel := context.WithTimeout(baseCtx, s.effectiveFlushTimeout())
		if err := s.client.Flush(ctx); err != nil {
			s.recordErr(err)
		}
		cancel()
	}
	if s.client != nil {
		s.client.Close()
	}
	return s.popErr()
}

func (s *KafkaSink) BytesWritten() int64 {
	return s.bytes.Load()
}
