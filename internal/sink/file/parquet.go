package file

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"

	"github.com/sian-io/datagen/internal/preset"
)

const parquetBatchSize = 1024

type ParquetSink struct {
	presetName string
	file       *os.File
	count      *countingWriter
	iotWriter  *parquet.GenericWriter[preset.IoTRecord]
	ecoWriter  *parquet.GenericWriter[preset.EcommerceRecord]
	iotBatch   []preset.IoTRecord
	ecoBatch   []preset.EcommerceRecord
	closed     bool
}

func NewParquetSink(path, presetName, compression string) (*ParquetSink, error) {
	if presetName != "iot" && presetName != "ecommerce" {
		return nil, fmt.Errorf("unsupported parquet preset %q", presetName)
	}

	var codec compress.Codec
	switch compression {
	case "", "none":
		codec = &parquet.Uncompressed
	case "snappy":
		codec = &parquet.Snappy
	case "zstd":
		codec = &parquet.Zstd
	default:
		return nil, fmt.Errorf("unsupported parquet compression %q", compression)
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create parent dir: %w", err)
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create parquet file: %w", err)
	}

	cw := &countingWriter{w: f}
	s := &ParquetSink{
		presetName: presetName,
		file:       f,
		count:      cw,
	}

	opt := parquet.Compression(codec)
	switch presetName {
	case "iot":
		s.iotWriter = parquet.NewGenericWriter[preset.IoTRecord](cw, opt)
		s.iotBatch = make([]preset.IoTRecord, 0, parquetBatchSize)
	case "ecommerce":
		s.ecoWriter = parquet.NewGenericWriter[preset.EcommerceRecord](cw, opt)
		s.ecoBatch = make([]preset.EcommerceRecord, 0, parquetBatchSize)
	}
	return s, nil
}

func (s *ParquetSink) Write(ev preset.Event) error {
	if s.closed {
		return os.ErrClosed
	}
	switch s.presetName {
	case "iot":
		s.iotBatch = append(s.iotBatch, preset.EventToIoTRecord(ev))
		if len(s.iotBatch) >= parquetBatchSize {
			return s.flushBatch()
		}
	case "ecommerce":
		s.ecoBatch = append(s.ecoBatch, preset.EventToEcommerceRecord(ev))
		if len(s.ecoBatch) >= parquetBatchSize {
			return s.flushBatch()
		}
	}
	return nil
}

func (s *ParquetSink) flushBatch() error {
	switch s.presetName {
	case "iot":
		if len(s.iotBatch) == 0 {
			return nil
		}
		_, err := s.iotWriter.Write(s.iotBatch)
		s.iotBatch = s.iotBatch[:0]
		return err
	case "ecommerce":
		if len(s.ecoBatch) == 0 {
			return nil
		}
		_, err := s.ecoWriter.Write(s.ecoBatch)
		s.ecoBatch = s.ecoBatch[:0]
		return err
	}
	return nil
}

func (s *ParquetSink) Flush() error {
	if s.closed {
		return os.ErrClosed
	}
	if err := s.flushBatch(); err != nil {
		return err
	}
	switch s.presetName {
	case "iot":
		return s.iotWriter.Flush()
	case "ecommerce":
		return s.ecoWriter.Flush()
	}
	return nil
}

func (s *ParquetSink) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true

	var errs []error
	if err := s.flushBatch(); err != nil {
		errs = append(errs, err)
	}
	switch s.presetName {
	case "iot":
		if err := s.iotWriter.Close(); err != nil {
			errs = append(errs, err)
		}
	case "ecommerce":
		if err := s.ecoWriter.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := s.file.Close(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (s *ParquetSink) BytesWritten() int64 {
	return s.count.bytesWritten()
}
