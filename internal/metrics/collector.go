// Package metrics provides real-time notification metrics collection.
package metrics

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/domain"
)

// Collector tracks real-time notification metrics using atomic counters.
type Collector struct {
	channels map[domain.Channel]*channelMetrics
}

type channelMetrics struct {
	sent       atomic.Int64
	failed     atomic.Int64
	queueDepth map[domain.Priority]*atomic.Int64
	latencies  *ringBuffer
	latMu      sync.Mutex
}

// New creates a new metrics collector pre-initialized for all channels.
func New() *Collector {
	c := &Collector{channels: make(map[domain.Channel]*channelMetrics)}
	for _, ch := range domain.AllChannels() {
		cm := &channelMetrics{
			queueDepth: make(map[domain.Priority]*atomic.Int64),
			latencies:  newRingBuffer(1000),
		}
		pris := []domain.Priority{domain.PriorityHigh, domain.PriorityNormal, domain.PriorityLow}
		for _, p := range pris {
			cm.queueDepth[p] = &atomic.Int64{}
		}
		c.channels[ch] = cm
	}
	return c
}

// RecordSent increments the sent counter for a channel.
func (c *Collector) RecordSent(ch domain.Channel) {
	c.channels[ch].sent.Add(1)
}

// RecordFailed increments the failed counter for a channel.
func (c *Collector) RecordFailed(ch domain.Channel) {
	c.channels[ch].failed.Add(1)
}

// RecordLatency records a delivery latency sample for a channel.
func (c *Collector) RecordLatency(ch domain.Channel, d time.Duration) {
	cm := c.channels[ch]
	cm.latMu.Lock()
	cm.latencies.add(d)
	cm.latMu.Unlock()
}

// SetQueueDepth sets the current queue depth for a channel and priority.
func (c *Collector) SetQueueDepth(ch domain.Channel, pri domain.Priority, depth int64) {
	c.channels[ch].queueDepth[pri].Store(depth)
}

// Snapshot returns a point-in-time snapshot of all metrics.
func (c *Collector) Snapshot() MetricsSnapshot {
	snap := MetricsSnapshot{
		Channels: make(map[domain.Channel]ChannelSnapshot),
	}

	for ch, cm := range c.channels {
		cs := ChannelSnapshot{
			Sent:       cm.sent.Load(),
			Failed:     cm.failed.Load(),
			QueueDepth: make(map[domain.Priority]int64),
		}
		for pri, d := range cm.queueDepth {
			cs.QueueDepth[pri] = d.Load()
		}

		cm.latMu.Lock()
		cs.LatencyP50 = cm.latencies.percentile(0.50)
		cs.LatencyP95 = cm.latencies.percentile(0.95)
		cs.LatencyP99 = cm.latencies.percentile(0.99)
		cm.latMu.Unlock()

		snap.Channels[ch] = cs
	}
	return snap
}

// MetricsSnapshot is a serializable point-in-time view of all metrics.
type MetricsSnapshot struct {
	Channels map[domain.Channel]ChannelSnapshot `json:"channels"`
}

// ChannelSnapshot holds metrics for a single channel.
type ChannelSnapshot struct {
	Sent       int64                     `json:"sent"`
	Failed     int64                     `json:"failed"`
	QueueDepth map[domain.Priority]int64 `json:"queue_depth"`
	LatencyP50 time.Duration             `json:"latency_p50_ms"`
	LatencyP95 time.Duration             `json:"latency_p95_ms"`
	LatencyP99 time.Duration             `json:"latency_p99_ms"`
}

// ringBuffer is a simple fixed-size circular buffer for latency samples.
type ringBuffer struct {
	buf  []time.Duration
	pos  int
	full bool
	size int
}

func newRingBuffer(size int) *ringBuffer {
	return &ringBuffer{buf: make([]time.Duration, size), size: size}
}

func (r *ringBuffer) add(d time.Duration) {
	r.buf[r.pos] = d
	r.pos++
	if r.pos >= r.size {
		r.pos = 0
		r.full = true
	}
}

func (r *ringBuffer) percentile(p float64) time.Duration {
	n := r.pos
	if r.full {
		n = r.size
	}
	if n == 0 {
		return 0
	}

	// Copy and sort the samples.
	samples := make([]time.Duration, n)
	if r.full {
		copy(samples, r.buf)
	} else {
		copy(samples, r.buf[:n])
	}
	slices.Sort(samples)

	idx := int(float64(n-1) * p)
	return samples[idx]
}
