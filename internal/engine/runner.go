package engine

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sian-io/datagen/internal/chaos"
	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/preset"
	"github.com/sian-io/datagen/internal/sink"
)

const DefaultBlockSize = 10_000

type GeneratorFactory func(id uint64) preset.Generator
type ChaosFactory func(id uint64) *chaos.Pipeline

type BatchRunner struct {
	cfg          config.Config
	genFactory   GeneratorFactory
	chaosFactory ChaosFactory
	out          sink.Sink
	metrics      *Metrics
	blockSize    int64
}

func NewBatchRunner(
	cfg config.Config,
	genFactory GeneratorFactory,
	chaosFactory ChaosFactory,
	out sink.Sink,
	metrics *Metrics,
) *BatchRunner {
	return &BatchRunner{
		cfg:          cfg,
		genFactory:   genFactory,
		chaosFactory: chaosFactory,
		out:          out,
		metrics:      metrics,
		blockSize:    DefaultBlockSize,
	}
}

type blockResult struct {
	blockID uint64
	events  []preset.Event
	delta   chaos.StatsDelta
}

func (r *BatchRunner) Run(ctx context.Context) (firstErr error) {
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	bc, hasByteCounter := r.out.(sink.ByteCounter)

	defer func() {
		if firstErr != nil {
			if aborter, ok := r.out.(sink.Aborter); ok {
				recordErr(aborter.Abort())
				return
			}
		}
		recordErr(r.out.Flush())
		recordErr(r.out.Close())
		if r.metrics != nil && hasByteCounter {
			r.metrics.SetBytes(bc.BytesWritten())
		}
	}()

	if err := ctx.Err(); err != nil {
		recordErr(err)
		return firstErr
	}

	if r.cfg.Rows <= 0 {
		return nil
	}

	blockSize := r.blockSize
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	numBlocks := uint64((r.cfg.Rows + blockSize - 1) / blockSize)
	workers := r.cfg.Workers
	if workers < 1 {
		workers = 1
	}
	if uint64(workers) > numBlocks {
		workers = int(numBlocks)
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	jobs := make(chan uint64, workers)
	results := make(chan blockResult, workers)
	window := uint64(max(2*workers, 2))
	var nextBlock atomic.Uint64
	advanceCh := make(chan struct{}, 1)

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for {
				select {
				case <-runCtx.Done():
					return
				case blockID, ok := <-jobs:
					if !ok {
						return
					}
					res := r.generateBlock(runCtx, blockID, blockSize)
					if runCtx.Err() != nil {
						return
					}
					select {
					case results <- res:
					case <-runCtx.Done():
						return
					}
				}
			}
		})
	}

	go func() {
		defer close(jobs)
		for blockID := range numBlocks {
			for blockID >= nextBlock.Load()+window {
				select {
				case <-advanceCh:
				case <-runCtx.Done():
					return
				}
			}
			select {
			case jobs <- blockID:
			case <-runCtx.Done():
				return
			}
		}
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	pending := make(map[uint64]blockResult, window)
	var curNext uint64

	writeBlock := func(res blockResult) error {
		for _, ev := range res.events {
			if err := r.out.Write(ev); err != nil {
				return err
			}
		}
		if r.metrics != nil {
			r.metrics.AddEvents(int64(len(res.events)))
			if res.delta.Duplicates > 0 {
				r.metrics.AddDuplicates(res.delta.Duplicates)
			}
			if res.delta.Late > 0 {
				r.metrics.AddLate(res.delta.Late)
			}
			if res.delta.Nulls > 0 {
				r.metrics.AddNulls(res.delta.Nulls)
			}
			if res.delta.Malformed > 0 {
				r.metrics.AddMalformed(res.delta.Malformed)
			}
			if hasByteCounter {
				r.metrics.SetBytes(bc.BytesWritten())
			}
		}
		return nil
	}

loop:
	for curNext < numBlocks {
		select {
		case <-runCtx.Done():
			recordErr(runCtx.Err())
			break loop
		case res, ok := <-results:
			if !ok {
				if err := runCtx.Err(); err != nil {
					recordErr(err)
				}
				break loop
			}
			pending[res.blockID] = res
			for {
				blk, ready := pending[curNext]
				if !ready {
					break
				}
				delete(pending, curNext)
				if err := writeBlock(blk); err != nil {
					recordErr(err)
					cancelRun()
					break loop
				}
				curNext++
				nextBlock.Store(curNext)
				select {
				case advanceCh <- struct{}{}:
				default:
				}
			}
		}
	}

	cancelRun()
	// Drain workers cleanly before deferred Flush/Close.
	for range results {
	}

	return firstErr
}

func (r *BatchRunner) generateBlock(ctx context.Context, blockID uint64, blockSize int64) blockResult {
	start := int64(blockID) * blockSize
	count := blockSize
	if rem := r.cfg.Rows - start; rem < count {
		count = rem
	}

	rng := NewBlockRNG(r.cfg.Seed, blockID)
	gen := r.genFactory(blockID)
	pipe := r.chaosFactory(blockID)

	events := make([]preset.Event, 0, count)
	var total chaos.StatsDelta
	noChaos := pipe.IsEmpty()

	for local := range count {
		if local&1023 == 0 && ctx.Err() != nil {
			break
		}
		globalIdx := start + local
		now := r.cfg.StartTime.Add(time.Duration(globalIdx) * time.Second)
		ev := gen.Next(rng, now, blockID, uint64(globalIdx))
		if noChaos {
			events = append(events, ev)
			continue
		}
		emitted, delta := pipe.Apply(ev, rng, now)
		events = append(events, emitted...)
		total.Duplicates += delta.Duplicates
		total.Late += delta.Late
		total.Nulls += delta.Nulls
		total.Malformed += delta.Malformed
	}

	return blockResult{
		blockID: blockID,
		events:  events,
		delta:   total,
	}
}
