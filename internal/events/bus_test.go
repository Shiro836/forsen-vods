package events

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestBusPublishSubscribeAndTopicIsolation(t *testing.T) {
	bus := NewBus()
	defer bus.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	jobsCh1 := bus.Subscribe(ctx, TopicJobs)
	jobsCh2 := bus.Subscribe(ctx, TopicJobs)
	liveCh := bus.Subscribe(ctx, TopicLive)

	evt := Event{
		Type:   JobStatusChanged,
		Scope:  map[string]string{"job_id": "abc"},
		UserID: "u1",
		Data:   map[string]string{"status": "running"},
	}
	bus.Publish(TopicJobs, evt)

	for i, ch := range []<-chan Event{jobsCh1, jobsCh2} {
		select {
		case got := <-ch:
			if got.Type != JobStatusChanged || got.Scope["job_id"] != "abc" || got.UserID != "u1" {
				t.Fatalf("subscriber %d got unexpected event: %+v", i, got)
			}
		case <-time.After(time.Second):
			t.Fatalf("subscriber %d timed out waiting for event", i)
		}
	}

	select {
	case unexpected := <-liveCh:
		t.Fatalf("live subscriber received jobs event: %+v", unexpected)
	default:
	}
}

func TestBusUnsubscribeOnContextCancel(t *testing.T) {
	bus := NewBus()
	defer bus.Close()

	ctx, cancel := context.WithCancel(context.Background())
	ch := bus.Subscribe(ctx, TopicClips)

	if got := bus.SubscriberCount(TopicClips); got != 1 {
		t.Fatalf("SubscriberCount = %d, want 1", got)
	}

	cancel()

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected channel to be closed after context cancel")
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for channel close on context cancel")
	}

	if got := bus.SubscriberCount(TopicClips); got != 0 {
		t.Fatalf("SubscriberCount after cancel = %d, want 0", got)
	}
}

func TestBusAlreadyCancelledContext(t *testing.T) {
	bus := NewBus()
	defer bus.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ch := bus.Subscribe(ctx, TopicArchives)
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected closed channel for already-cancelled context")
		}
	default:
		t.Fatalf("expected immediately closed channel")
	}
}

func TestBusSlowSubscriberNeverBlocksPublish(t *testing.T) {
	bus := NewBusWithBuffer(8)
	defer bus.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := bus.Subscribe(ctx, TopicJobs)

	done := make(chan struct{})
	go func() {
		for i := 0; i < 200; i++ {
			bus.Publish(TopicJobs, Event{Type: JobProgress, Data: i})
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("Publish blocked on slow subscriber")
	}

	var received []int
	for {
		select {
		case evt := <-ch:
			received = append(received, evt.Data.(int))
		default:
			goto drained
		}
	}
drained:
	if len(received) == 0 || len(received) > 8 {
		t.Fatalf("expected between 1 and 8 buffered events, got %d", len(received))
	}
	if received[len(received)-1] != 199 {
		t.Fatalf("expected newest event 199 to be retained, got %d", received[len(received)-1])
	}
}

func TestBusCloseIdempotentAndClosesSubscribers(t *testing.T) {
	bus := NewBus()
	ch := bus.Subscribe(context.Background(), TopicLive)

	bus.Close()
	bus.Close() // idempotent

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected subscriber channel closed after Close()")
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for channel close")
	}

	// Publish after Close must not panic.
	bus.Publish(TopicLive, Event{Type: LiveStateChanged})

	// Subscribe after Close returns a closed channel immediately.
	ch2 := bus.Subscribe(context.Background(), TopicLive)
	if _, ok := <-ch2; ok {
		t.Fatalf("expected closed channel when subscribing to closed bus")
	}

	// Nil bus operations must be safe no-ops.
	var nilBus *Bus
	nilBus.Publish(TopicJobs, Event{Type: JobProgress})
	nilBus.Close()
	if _, ok := <-nilBus.Subscribe(context.Background(), TopicJobs); ok {
		t.Fatalf("expected closed channel from nil bus")
	}
}

func TestBusConcurrentPublishSubscribeUnsubscribeClose(t *testing.T) {
	bus := NewBusWithBuffer(16)
	topics := []string{TopicJobs, TopicLive, TopicClips, TopicArchives, TopicPermissions}

	var wg sync.WaitGroup

	// Concurrent publishers
	for p := 0; p < 8; p++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				bus.Publish(topics[(id+i)%len(topics)], Event{
					Type: JobProgress,
					Data: i,
				})
			}
		}(p)
	}

	// Concurrent subscribers that cancel mid-stream
	for s := 0; s < 16; s++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			ch := bus.Subscribe(ctx, topics[id%len(topics)])
			count := 0
			for range ch {
				count++
				if count >= 10 {
					cancel()
					break
				}
			}
			// Drain until closed
			for range ch {
			}
		}(s)
	}

	// Concurrent closer
	time.AfterFunc(5*time.Millisecond, func() {
		bus.Close()
	})

	wg.Wait()
	bus.Close()
}

func TestBusPermissionsTopic(t *testing.T) {
	bus := NewBus()
	defer bus.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	permCh := bus.Subscribe(ctx, TopicPermissions)
	jobsCh := bus.Subscribe(ctx, TopicJobs)

	bus.Publish(TopicPermissions, Event{
		Type: PermissionsUpdated,
		Data: map[string]string{"role": "mod"},
	})

	select {
	case got := <-permCh:
		if got.Type != PermissionsUpdated {
			t.Fatalf("got event type %q, want %q", got.Type, PermissionsUpdated)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for permissions event")
	}

	select {
	case unexpected := <-jobsCh:
		t.Fatalf("jobs subscriber received permissions event: %+v", unexpected)
	default:
	}
}
