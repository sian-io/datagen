package file

import (
	"encoding/csv"
	"fmt"
	"os"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

type CSVSink struct {
	cw      *compressedWriter
	csvw    *csv.Writer
	columns []string
	row     []string
}

func NewCSVSink(path string, columns []string, compression string) (*CSVSink, error) {
	cw, err := openCompressedWriter(path, compression)
	if err != nil {
		return nil, err
	}
	cols := make([]string, len(columns))
	copy(cols, columns)

	csvw := csv.NewWriter(cw.bw)
	if err := csvw.Write(cols); err != nil {
		_ = cw.Close()
		return nil, fmt.Errorf("write csv header: %w", err)
	}

	return &CSVSink{
		cw:      cw,
		csvw:    csvw,
		columns: cols,
		row:     make([]string, len(cols)),
	}, nil
}

func (s *CSVSink) Write(ev preset.Event) error {
	if s.cw.closed {
		return os.ErrClosed
	}
	if len(ev.RawPayload) > 0 {
		s.csvw.Flush()
		if err := s.csvw.Error(); err != nil {
			return err
		}
		if _, err := s.cw.bw.Write(ev.RawPayload); err != nil {
			return err
		}
		return s.cw.bw.WriteByte('\n')
	}

	for i, col := range s.columns {
		switch col {
		case "event_id":
			s.row[i] = ev.EventID
		case "event_time":
			s.row[i] = ev.EventTime.UTC().Format(time.RFC3339Nano)
		case "ingested_at":
			s.row[i] = ev.IngestedAt.UTC().Format(time.RFC3339Nano)
		default:
			v, ok := ev.Fields[col]
			if !ok || v == nil {
				s.row[i] = ""
			} else if t, ok := v.(time.Time); ok {
				s.row[i] = t.UTC().Format(time.RFC3339Nano)
			} else {
				s.row[i] = fmt.Sprint(v)
			}
		}
	}
	return s.csvw.Write(s.row)
}

func (s *CSVSink) Flush() error {
	if s.cw.closed {
		return os.ErrClosed
	}
	s.csvw.Flush()
	if err := s.csvw.Error(); err != nil {
		return err
	}
	return s.cw.Flush()
}

func (s *CSVSink) Close() error {
	if s.cw.closed {
		return nil
	}
	s.csvw.Flush()
	csvErr := s.csvw.Error()
	closeErr := s.cw.Close()
	if csvErr != nil {
		return csvErr
	}
	return closeErr
}

func (s *CSVSink) BytesWritten() int64 { return s.cw.BytesWritten() }
