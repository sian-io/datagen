package file

import (
	"encoding/json/v2"
	"os"

	"github.com/sian-io/datagen/internal/preset"
)

type NDJSONSink struct {
	cw *compressedWriter
}

func NewNDJSONSink(path, compression string) (*NDJSONSink, error) {
	cw, err := openCompressedWriter(path, compression)
	if err != nil {
		return nil, err
	}
	return &NDJSONSink{cw: cw}, nil
}

func (s *NDJSONSink) Write(ev preset.Event) error {
	if s.cw.closed {
		return os.ErrClosed
	}
	if len(ev.RawPayload) > 0 {
		if _, err := s.cw.bw.Write(ev.RawPayload); err != nil {
			return err
		}
		return s.cw.bw.WriteByte('\n')
	}
	if err := json.MarshalWrite(s.cw.bw, ev.FlatMap(), json.Deterministic(true)); err != nil {
		return err
	}
	return s.cw.bw.WriteByte('\n')
}

func (s *NDJSONSink) Flush() error        { return s.cw.Flush() }
func (s *NDJSONSink) Close() error        { return s.cw.Close() }
func (s *NDJSONSink) BytesWritten() int64 { return s.cw.BytesWritten() }
