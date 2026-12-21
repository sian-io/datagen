package file

import (
	"bufio"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
)

const bufferSize = 64 * 1024

type countingWriter struct {
	w io.Writer
	n atomic.Int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n.Add(int64(n))
	return n, err
}

func (c *countingWriter) bytesWritten() int64 {
	return c.n.Load()
}

type compressedWriter struct {
	file   *os.File
	count  *countingWriter
	comp   io.Closer
	bw     *bufio.Writer
	closed bool
}

func openCompressedWriter(path, compression string) (*compressedWriter, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create parent dir: %w", err)
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create output file: %w", err)
	}

	cw := &countingWriter{w: f}
	var dst io.Writer = cw
	var comp io.Closer

	switch compression {
	case "", "none":
	case "gzip":
		gw := gzip.NewWriter(cw)
		dst = gw
		comp = gw
	case "zstd":
		zw, err := zstd.NewWriter(cw)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("init zstd writer: %w", err)
		}
		dst = zw
		comp = zw
	default:
		_ = f.Close()
		return nil, fmt.Errorf("unsupported compression %q", compression)
	}

	return &compressedWriter{
		file:  f,
		count: cw,
		comp:  comp,
		bw:    bufio.NewWriterSize(dst, bufferSize),
	}, nil
}

func (w *compressedWriter) BytesWritten() int64 {
	return w.count.bytesWritten()
}

func (w *compressedWriter) Flush() error {
	if w.closed {
		return os.ErrClosed
	}
	return w.bw.Flush()
}

func (w *compressedWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true

	var errs []error
	if err := w.bw.Flush(); err != nil {
		errs = append(errs, err)
	}
	if w.comp != nil {
		if err := w.comp.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if err := w.file.Close(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
