package sink

import "github.com/sian-io/datagen/internal/preset"

type Sink interface {
	Write(ev preset.Event) error
	Flush() error
	Close() error
}

type ByteCounter interface {
	BytesWritten() int64
}

type Aborter interface {
	Abort() error
}
