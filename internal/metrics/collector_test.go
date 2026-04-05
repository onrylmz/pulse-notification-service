package metrics

import (
	"testing"
	"time"

	"github.com/onrylmz/pulse-notification-service/internal/domain"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

func TestCollectorRecordAndSnapshot(t *testing.T) {
	c := New()

	c.RecordSent(domain.ChannelEmail)
	c.RecordSent(domain.ChannelEmail)
	c.RecordFailed(domain.ChannelEmail)
	c.RecordSent(domain.ChannelSMS)

	c.SetQueueDepth(domain.ChannelEmail, domain.PriorityHigh, 5)
	c.SetQueueDepth(domain.ChannelSMS, domain.PriorityNormal, 10)

	c.RecordLatency(domain.ChannelEmail, 100*time.Millisecond)
	c.RecordLatency(domain.ChannelEmail, 200*time.Millisecond)
	c.RecordLatency(domain.ChannelEmail, 300*time.Millisecond)

	snap := c.Snapshot()

	tests := []struct {
		desc string
		got  ChannelSnapshot
		want ChannelSnapshot
	}{
		{
			desc: "email channel",
			got:  snap.Channels[domain.ChannelEmail],
			want: ChannelSnapshot{
				Sent:   2,
				Failed: 1,
				QueueDepth: map[domain.Priority]int64{
					domain.PriorityHigh:   5,
					domain.PriorityNormal: 0,
					domain.PriorityLow:    0,
				},
				LatencyP50: 200 * time.Millisecond,
				LatencyP95: 200 * time.Millisecond,
				LatencyP99: 200 * time.Millisecond,
			},
		},
		{
			desc: "sms channel",
			got:  snap.Channels[domain.ChannelSMS],
			want: ChannelSnapshot{
				Sent:   1,
				Failed: 0,
				QueueDepth: map[domain.Priority]int64{
					domain.PriorityHigh:   0,
					domain.PriorityNormal: 10,
					domain.PriorityLow:    0,
				},
			},
		},
		{
			desc: "push channel untouched",
			got:  snap.Channels[domain.ChannelPush],
			want: ChannelSnapshot{
				Sent:   0,
				Failed: 0,
				QueueDepth: map[domain.Priority]int64{
					domain.PriorityHigh:   0,
					domain.PriorityNormal: 0,
					domain.PriorityLow:    0,
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			// Ignore latency fields for channels that have no samples.
			opts := cmpopts.IgnoreFields(ChannelSnapshot{}, "LatencyP50", "LatencyP95", "LatencyP99")

			if tc.want.LatencyP50 != 0 {
				// Compare with latency when expected.
				if diff := cmp.Diff(tc.want, tc.got); diff != "" {
					t.Errorf("%s: snapshot mismatch (-want, +got): %s", tc.desc, diff)
				}
				return
			}
			if diff := cmp.Diff(tc.want, tc.got, opts); diff != "" {
				t.Errorf("%s: snapshot mismatch (-want, +got): %s", tc.desc, diff)
			}
		})
	}
}

func TestRingBufferPercentile(t *testing.T) {
	rb := newRingBuffer(10)

	// Empty buffer.
	if got := rb.percentile(0.5); got != 0 {
		t.Errorf("empty p50: got: %v, want: 0", got)
	}

	// Add samples.
	for i := 1; i <= 10; i++ {
		rb.add(time.Duration(i) * time.Millisecond)
	}

	tests := []struct {
		desc string
		p    float64
		want time.Duration
	}{
		{desc: "p50", p: 0.50, want: 5 * time.Millisecond},
		{desc: "p95", p: 0.95, want: 9 * time.Millisecond},
		{desc: "p99", p: 0.99, want: 9 * time.Millisecond},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			got := rb.percentile(tc.p)
			if got != tc.want {
				t.Errorf("%s: got: %v, want: %v", tc.desc, got, tc.want)
			}
		})
	}
}
