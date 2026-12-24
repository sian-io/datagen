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

type StreamController interface {
	TogglePause() bool
	IsPaused() bool
	TriggerSpike(dur time.Duration)
	InSpike() bool
}

type StreamRunner struct {
	cfg          config.Config
	genFactory   GeneratorFactory
	chaosFactory ChaosFactory
	out          sink.Sink
	metrics      *Metrics

	paused           atomic.Bool
	manualSpikeUntil atomic.Int64 // UnixNano
	scheduledSpike   atomic.Bool
}

func NewStreamRunner(
	cfg config.Config,
	genFactory GeneratorFactory,
	chaosFactory ChaosFactory,
	out sink.Sink,
	metrics *Metrics,
) *StreamRunner {
	return &StreamRunner{
		cfg:          cfg,
		genFactory:   genFactory,
		chaosFactory: chaosFactory,
		out:          out,
		metrics:      metrics,
	}
}

func (s *StreamRunner) TogglePause() bool {
	for {
		cur := s.paused.Load()
		next := !cur
		if s.paused.CompareAndSwap(cur, next) {
			return next
		}
	}
}

func (s *StreamRunner) IsPaused() bool {
	return s.paused.Load()
}

func (s *StreamRunner) TriggerSpike(dur time.Duration) {
	if dur <= 0 {
		return
	}
	until := time.Now().Add(dur).UnixNano()
	for {
		cur := s.manualSpikeUntil.Load()
		if until <= cur || s.manualSpikeUntil.CompareAndSwap(cur, until) {
			return
		}
	}
}

func (s *StreamRunner) InSpike() bool {
	if s.scheduledSpike.Load() {
		return true
	}
	return time.Now().UnixNano() < s.manualSpikeUntil.Load()
}

func (s *StreamRunner) effectiveRate(elapsed time.Duration) (float64, bool) {
	inScheduled := false
	if s.cfg.Chaos.SpikeEvery > 0 && s.cfg.Chaos.SpikeDur > 0 && elapsed >= s.cfg.Chaos.SpikeEvery {
		if (elapsed % s.cfg.Chaos.SpikeEvery) < s.cfg.Chaos.SpikeDur {
			inScheduled = true
		}
	}
	s.scheduledSpike.Store(inScheduled)

	inManual := time.Now().UnixNano() < s.manualSpikeUntil.Load()
	if inScheduled || inManual {
		mult := s.cfg.Chaos.SpikeMult
		if mult <= 1 {
			mult = 3.0
		}
		return s.cfg.Rate * mult, true
	}
	return s.cfg.Rate, false
}

func EffectiveStreamWorkers(workers int) int {
	if workers < 1 {
		return 1
	}
	if workers > 4 {
		// Keep streaming contention low while preserving multi-worker PCG isolation.
		return 4
	}
	return workers
}

func (s *StreamRunner) Run(ctx context.Context) (firstErr error) {
	var errMu sync.Mutex
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	bc, hasByteCounter := s.out.(sink.ByteCounter)

	defer func() {
		recordErr(s.out.Flush())
		recordErr(s.out.Close())
		if s.metrics != nil && hasByteCounter {
			s.metrics.SetBytes(bc.BytesWritten())
		}
	}()

	runCtx := ctx
	var cancelRun context.CancelFunc
	if s.cfg.Duration > 0 {
		runCtx, cancelRun = context.WithTimeout(ctx, s.cfg.Duration)
	} else {
		runCtx, cancelRun = context.WithCancel(ctx)
	}
	defer cancelRun()

	if runCtx.Err() != nil {
		return nil
	}

	workers := EffectiveStreamWorkers(s.cfg.Workers)

	tokensCh := make(chan struct{}, max(workers*4, 16))
	start := time.Now()
	anchor := s.cfg.StartTime.UTC()
	if s.cfg.StartTime.IsZero() {
		anchor = start.UTC()
	}
	var writeMu sync.Mutex
	var wg sync.WaitGroup

	for workerID := range uint64(workers) {
		wg.Go(func() {
			rng := NewWorkerRNG(s.cfg.Seed, workerID)
			gen := s.genFactory(workerID)
			pipe := s.chaosFactory(workerID)
			noChaos := pipe.IsEmpty()
			var seq uint64

			for {
				select {
				case <-runCtx.Done():
					return
				case _, ok := <-tokensCh:
					if !ok {
						return
					}
					now := anchor.Add(time.Since(start))
					ev := gen.Next(rng, now, workerID, seq)
					seq++
					var emitted []preset.Event
					var delta chaos.StatsDelta
					if noChaos {
						writeMu.Lock()
						if err := s.out.Write(ev); err != nil {
							recordErr(err)
							writeMu.Unlock()
							cancelRun()
							return
						}
						writeMu.Unlock()
						if s.metrics != nil {
							s.metrics.AddEvents(1)
							if hasByteCounter {
								s.metrics.SetBytes(bc.BytesWritten())
							}
						}
						continue
					}
					emitted, delta = pipe.Apply(ev, rng, now)

					writeMu.Lock()
					for _, item := range emitted {
						if err := s.out.Write(item); err != nil {
							recordErr(err)
							writeMu.Unlock()
							cancelRun()
							return
						}
					}
					writeMu.Unlock()

					if s.metrics != nil {
						s.metrics.AddEvents(int64(len(emitted)))
						if delta.Duplicates > 0 {
							s.metrics.AddDuplicates(delta.Duplicates)
						}
						if delta.Late > 0 {
							s.metrics.AddLate(delta.Late)
						}
						if delta.Nulls > 0 {
							s.metrics.AddNulls(delta.Nulls)
						}
						if delta.Malformed > 0 {
							s.metrics.AddMalformed(delta.Malformed)
						}
						if hasByteCounter {
							s.metrics.SetBytes(bc.BytesWritten())
						}
					}
				}
			}
		})
	}

	lastRefill := start
	var tokens float64
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	for {
		if runCtx.Err() != nil {
			break
		}

		now := time.Now()
		dt := now.Sub(lastRefill)
		lastRefill = now

		if s.paused.Load() {
			tokens = 0
			timer.Reset(20 * time.Millisecond)
			select {
			case <-runCtx.Done():
			case <-timer.C:
			}
			continue
		}

		rate, _ := s.effectiveRate(now.Sub(start))
		tokens += dt.Seconds() * rate
		maxBurst := max(1.0, min(rate*0.02, 50.0))
		if tokens > maxBurst {
			tokens = maxBurst
		}

		sent := false
		for tokens >= 1.0 {
			select {
			case <-runCtx.Done():
				goto done
			case tokensCh <- struct{}{}:
				tokens -= 1.0
				sent = true
			}
		}

		if sent {
			continue
		}

		waitDur := time.Duration(((1.0 - tokens) / rate) * float64(time.Second))
		if waitDur < time.Millisecond {
			waitDur = time.Millisecond
		}
		if waitDur > 20*time.Millisecond {
			waitDur = 20 * time.Millisecond
		}
		timer.Reset(waitDur)
		select {
		case <-runCtx.Done():
		case <-timer.C:
		}
	}

done:
	close(tokensCh)
	wg.Wait()
	return firstErr
}
