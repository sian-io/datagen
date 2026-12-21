package engine

import "math/rand/v2"

// NewBlockRNG returns an isolated deterministic PCG PRNG for a batch block.
func NewBlockRNG(seed, blockID uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, blockID))
}

// NewWorkerRNG returns an isolated deterministic PCG PRNG for a streaming worker.
func NewWorkerRNG(seed, workerID uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, workerID))
}
