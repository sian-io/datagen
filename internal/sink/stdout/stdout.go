package stdout

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/sian-io/datagen/internal/preset"
)

type StdoutSink struct {
	mu    sync.Mutex
	w     io.Writer
	bytes atomic.Int64
	buf   bytes.Buffer
}

func New(w io.Writer) *StdoutSink {
	if w == nil {
		w = os.Stdout
	}
	return &StdoutSink{w: w}
}

func (s *StdoutSink) Write(ev preset.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.buf.Reset()
	if len(ev.RawPayload) > 0 {
		s.buf.Write(ev.RawPayload)
	} else {
		if err := json.MarshalWrite(&s.buf, ev.FlatMap(), json.Deterministic(true)); err != nil {
			return err
		}
	}
	s.buf.WriteByte('\n')

	n, err := s.w.Write(s.buf.Bytes())
	s.bytes.Add(int64(n))
	return err
}

func (s *StdoutSink) Flush() error { return nil }
func (s *StdoutSink) Close() error { return nil }

func (s *StdoutSink) BytesWritten() int64 {
	return s.bytes.Load()
}
