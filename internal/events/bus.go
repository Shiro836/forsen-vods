package events

import (
	"context"
	"sync"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

// DefaultBufferSize is the per-subscriber channel buffer capacity used by NewBus.
const DefaultBufferSize = 64

type subscriber struct {
	id     uint64
	mu     sync.Mutex
	ch     chan Event
	closed bool
	stop   func() bool
}

// Bus is an in-process, concurrency-safe publish/subscribe event bus.
// Publish never blocks slow subscribers; when a subscriber's buffer is full,
// the oldest buffered event is evicted to make room for the newest event.
type Bus struct {
	mu      sync.RWMutex
	bufSize int
	nextID  uint64
	closed  bool
	subs    map[string]map[uint64]*subscriber
}

// NewBus creates a new Bus with DefaultBufferSize per subscriber.
func NewBus() *Bus {
	return NewBusWithBuffer(DefaultBufferSize)
}

// NewBusWithBuffer creates a new Bus with the given per-subscriber channel buffer size.
// If bufSize <= 0, DefaultBufferSize is used.
func NewBusWithBuffer(bufSize int) *Bus {
	if bufSize <= 0 {
		bufSize = DefaultBufferSize
	}
	return &Bus{
		bufSize: bufSize,
		subs:    make(map[string]map[uint64]*subscriber),
	}
}

// Publish sends evt to all current subscribers of topic without blocking.
// Calling Publish on a nil or closed Bus is a safe no-op.
func (b *Bus) Publish(topic string, evt Event) {
	if b == nil {
		return
	}

	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.closed {
		return
	}

	metrics.EventBusPublishedTotal.WithLabelValues(topic).Inc()

	topicSubs := b.subs[topic]
	if len(topicSubs) == 0 {
		return
	}

	for _, sub := range topicSubs {
		sub.mu.Lock()
		if sub.closed {
			sub.mu.Unlock()
			continue
		}
		select {
		case sub.ch <- evt:
		default:
			// Atomically evict the oldest buffered event so Publish never blocks a worker.
			select {
			case <-sub.ch:
				metrics.EventBusDroppedTotal.WithLabelValues(topic).Inc()
			default:
			}
			select {
			case sub.ch <- evt:
			default:
				metrics.EventBusDroppedTotal.WithLabelValues(topic).Inc()
			}
		}
		sub.mu.Unlock()
	}
}

// Subscribe registers a buffered channel for topic and returns it.
// The subscription is automatically removed and the channel closed when ctx is
// cancelled or when Close is called on the Bus.
func (b *Bus) Subscribe(ctx context.Context, topic string) <-chan Event {
	if b == nil {
		ch := make(chan Event)
		close(ch)
		return ch
	}

	if ctx == nil {
		ctx = context.Background()
	}

	b.mu.Lock()
	if b.closed || ctx.Err() != nil {
		b.mu.Unlock()
		ch := make(chan Event)
		close(ch)
		return ch
	}

	b.nextID++
	id := b.nextID
	sub := &subscriber{
		id: id,
		ch: make(chan Event, b.bufSize),
	}
	if b.subs[topic] == nil {
		b.subs[topic] = make(map[uint64]*subscriber)
	}
	b.subs[topic][id] = sub
	sub.stop = context.AfterFunc(ctx, func() {
		b.unsubscribe(topic, id)
	})
	b.mu.Unlock()

	return sub.ch
}

func (b *Bus) unsubscribe(topic string, id uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return
	}

	topicSubs := b.subs[topic]
	sub, ok := topicSubs[id]
	if !ok {
		return
	}

	delete(topicSubs, id)
	if len(topicSubs) == 0 {
		delete(b.subs, topic)
	}
	sub.mu.Lock()
	if !sub.closed {
		sub.closed = true
		close(sub.ch)
	}
	sub.mu.Unlock()
}

// SubscriberCount returns the number of active subscribers on topic.
func (b *Bus) SubscriberCount(topic string) int {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.subs[topic])
}

// Close shuts down the Bus, closing all active subscriber channels.
// Calling Close multiple times or on a nil Bus is safe.
func (b *Bus) Close() {
	if b == nil {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return
	}
	b.closed = true

	for topic, topicSubs := range b.subs {
		for id, sub := range topicSubs {
			if sub.stop != nil {
				sub.stop()
			}
			sub.mu.Lock()
			if !sub.closed {
				sub.closed = true
				close(sub.ch)
			}
			sub.mu.Unlock()
			delete(topicSubs, id)
		}
		delete(b.subs, topic)
	}
}
