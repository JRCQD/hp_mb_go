package bus

import (
	"sync/atomic"
	"time"

	"hp_go/protocol"
)

type Metrics struct {
	started              time.Time
	activeConnections    atomic.Int64
	acceptedConnections  atomic.Uint64
	closedConnections    atomic.Uint64
	publishedMessages    atomic.Uint64
	publishedBytes       atomic.Uint64
	deliveredMessages    atomic.Uint64
	deliveredBytes       atomic.Uint64
	deliverySamples      atomic.Uint64
	deliveryLatencyNanos atomic.Uint64
	maxLatencyNanos      atomic.Uint64
}

type MetricsSnapshot struct {
	At                   time.Time
	Started              time.Time
	ActiveConnections    int64
	AcceptedConnections  uint64
	ClosedConnections    uint64
	PublishedMessages    uint64
	PublishedBytes       uint64
	DeliveredMessages    uint64
	DeliveredBytes       uint64
	DeliverySamples      uint64
	DeliveryLatencyTotal time.Duration
	MaxDeliveryLatency   time.Duration
}

func newMetrics() *Metrics {
	return &Metrics{started: time.Now()}
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		At:                   time.Now(),
		Started:              m.started,
		ActiveConnections:    m.activeConnections.Load(),
		AcceptedConnections:  m.acceptedConnections.Load(),
		ClosedConnections:    m.closedConnections.Load(),
		PublishedMessages:    m.publishedMessages.Load(),
		PublishedBytes:       m.publishedBytes.Load(),
		DeliveredMessages:    m.deliveredMessages.Load(),
		DeliveredBytes:       m.deliveredBytes.Load(),
		DeliverySamples:      m.deliverySamples.Load(),
		DeliveryLatencyTotal: time.Duration(m.deliveryLatencyNanos.Load()),
		MaxDeliveryLatency:   time.Duration(m.maxLatencyNanos.Load()),
	}
}

func (m MetricsSnapshot) AverageDeliveryLatency() time.Duration {
	if m.DeliverySamples == 0 {
		return 0
	}
	return m.DeliveryLatencyTotal / time.Duration(m.DeliverySamples)
}

func (m *Metrics) recordAccepted() {
	m.acceptedConnections.Add(1)
	m.activeConnections.Add(1)
}

func (m *Metrics) recordClosed() {
	m.closedConnections.Add(1)
	m.activeConnections.Add(-1)
}

func (m *Metrics) recordPublished(payloadSize int) {
	m.publishedMessages.Add(1)
	m.publishedBytes.Add(uint64(payloadSize))
}

func (m *Metrics) recordDelivered(message protocol.Message) {
	m.deliveredMessages.Add(1)
	m.deliveredBytes.Add(uint64(len(message.Message)))

	if message.EnqueuedAt.IsZero() {
		return
	}

	latency := time.Since(message.EnqueuedAt)
	if latency < 0 {
		return
	}

	m.deliverySamples.Add(1)
	m.deliveryLatencyNanos.Add(uint64(latency))
	for {
		current := m.maxLatencyNanos.Load()
		if uint64(latency) <= current || m.maxLatencyNanos.CompareAndSwap(current, uint64(latency)) {
			return
		}
	}
}
