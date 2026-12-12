// Package metrics holds the latency histogram the engine reports on its
// status endpoint.
package metrics

import (
	"math/bits"
	"sync/atomic"
	"time"
)

const (
	// subBits sets the resolution: each power of two is split into 2^subBits
	// buckets, so a reported value is within 1/32 (about 3%) of the truth.
	subBits  = 5
	subCount = 1 << subBits

	// Enough groups for every non-negative int64.
	numBuckets = (63 - subBits + 1) * subCount
)

// Histogram counts durations in buckets whose width grows with the value,
// so it covers nanoseconds to hours in about 15 KB with a bounded relative
// error. Record is lock-free, allocation-free and safe for concurrent use,
// which makes it cheap enough to call on every event.
//
// Averages hide the slow requests that users notice. A histogram keeps
// them: ask it for p99 and p99.9, and always look at Max.
type Histogram struct {
	counts [numBuckets]atomic.Uint64
	total  atomic.Uint64
	max    atomic.Int64
}

// bucketIndex maps a value to its bucket. Values below subCount get one
// bucket each. Above that, the position of the top bit selects a group and
// the next subBits bits select the bucket within it.
func bucketIndex(v uint64) int {
	if v < subCount {
		return int(v)
	}
	top := bits.Len64(v) - 1 // index of the highest set bit, >= subBits
	shift := top - subBits
	sub := (v >> shift) & (subCount - 1)
	return (shift+1)*subCount + int(sub)
}

// bucketLow is the smallest value that maps to bucket i.
func bucketLow(i int) uint64 {
	if i < subCount {
		return uint64(i)
	}
	shift := i/subCount - 1
	return uint64(subCount+i%subCount) << shift
}

// Record adds one observation. Negative durations count as zero.
func (h *Histogram) Record(d time.Duration) {
	if d < 0 {
		d = 0
	}
	h.counts[bucketIndex(uint64(d))].Add(1)
	h.total.Add(1)
	for {
		old := h.max.Load()
		if int64(d) <= old || h.max.CompareAndSwap(old, int64(d)) {
			return
		}
	}
}

// Merge adds every observation in other to h.
//
// Record is cheap because it touches only this histogram's memory. When
// many goroutines record into one histogram they fight over the same cache
// lines and each call gets several times slower. Under heavy parallel load,
// give each worker its own histogram and Merge them when reporting.
func (h *Histogram) Merge(other *Histogram) {
	for i := range other.counts {
		if n := other.counts[i].Load(); n != 0 {
			h.counts[i].Add(n)
		}
	}
	h.total.Add(other.total.Load())
	for m := other.max.Load(); ; {
		old := h.max.Load()
		if m <= old || h.max.CompareAndSwap(old, m) {
			return
		}
	}
}

// Count reports how many observations were recorded.
func (h *Histogram) Count() uint64 { return h.total.Load() }

// Max reports the largest observation, exactly.
func (h *Histogram) Max() time.Duration { return time.Duration(h.max.Load()) }

// Quantile reports a value v such that at least a fraction q of the
// observations are <= v. q is clamped to [0, 1]. The answer is the upper
// edge of the bucket that holds the q-th observation, so it never
// under-reports, and it is capped at Max.
//
// Reading while other goroutines record gives a result that is accurate to
// within the observations in flight.
func (h *Histogram) Quantile(q float64) time.Duration {
	total := h.total.Load()
	if total == 0 {
		return 0
	}
	q = min(max(q, 0), 1)
	rank := uint64(q * float64(total))
	if float64(rank) < q*float64(total) {
		rank++ // round up: the rank-th smallest observation
	}
	rank = max(rank, 1)

	var seen uint64
	for i := range h.counts {
		seen += h.counts[i].Load()
		if seen >= rank {
			if i == numBuckets-1 {
				return h.Max()
			}
			upper := time.Duration(bucketLow(i+1) - 1)
			return min(upper, h.Max())
		}
	}
	return h.Max()
}
