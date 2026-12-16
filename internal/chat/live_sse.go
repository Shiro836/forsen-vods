package chat

import (
	"context"
	"time"

	"github.com/Shiro836/forsen-vods/internal/events"
)

// LiveChatBatch is the JSON payload published on events.TopicChat as events.ChatMessages.
type LiveChatBatch struct {
	ArchiveID string                   `json:"archive_id"`
	Messages  []Message                `json:"messages"`
	Emotes    map[string]ManifestEmote `json:"emotes,omitempty"`
}

func (r *LiveRecorder) enqueueLiveMessage(msg Message) {
	if r.events == nil {
		return
	}

	r.liveMu.Lock()
	r.liveQueue = append(r.liveQueue, msg)
	shouldFlushNow := len(r.liveQueue) >= r.liveBatchMax ||
		r.liveLastPublish.IsZero() ||
		time.Since(r.liveLastPublish) >= r.liveFlush
	r.liveMu.Unlock()

	if shouldFlushNow {
		r.flushLiveStep()
		if r.hasLivePending() {
			r.signalLivePublish()
		}
		return
	}
	r.signalLivePublish()
}

func (r *LiveRecorder) enqueueLiveEmote(code string, emote ManifestEmote) {
	if r.events == nil || code == "" {
		return
	}

	r.liveMu.Lock()
	if r.liveEmotes == nil {
		r.liveEmotes = make(map[string]ManifestEmote)
	}
	r.liveEmotes[code] = emote
	r.liveMu.Unlock()

	r.signalLivePublish()
}

func (r *LiveRecorder) signalLivePublish() {
	select {
	case r.liveNotifyCh <- struct{}{}:
	default:
	}
}

func (r *LiveRecorder) hasLivePending() bool {
	r.liveMu.Lock()
	pending := len(r.liveQueue) > 0 || len(r.liveEmotes) > 0
	r.liveMu.Unlock()
	return pending
}

func (r *LiveRecorder) nextLiveFlushDelay() time.Duration {
	r.liveMu.Lock()
	last := r.liveLastPublish
	r.liveMu.Unlock()

	if last.IsZero() {
		return 0
	}
	remaining := r.liveFlush - time.Since(last)
	if remaining < 0 {
		return 0
	}
	return remaining
}

func (r *LiveRecorder) livePublishLoop(ctx context.Context) {
	if r.events == nil {
		return
	}

	var (
		timer  *time.Timer
		timerC <-chan time.Time
	)
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
			timerC = nil
		}
	}
	defer stopTimer()

	for {
		select {
		case <-ctx.Done():
			r.flushAllLivePending()
			return
		case <-r.liveNotifyCh:
			if timer != nil {
				continue
			}
			delay := r.nextLiveFlushDelay()
			if delay <= 0 {
				r.flushLiveStep()
				if r.hasLivePending() {
					timer = time.NewTimer(r.liveFlush)
					timerC = timer.C
				}
			} else {
				timer = time.NewTimer(delay)
				timerC = timer.C
			}
		case <-timerC:
			timer = nil
			timerC = nil
			r.flushLiveStep()
			if r.hasLivePending() {
				timer = time.NewTimer(r.liveFlush)
				timerC = timer.C
			}
		}
	}
}

func (r *LiveRecorder) flushLiveStep() bool {
	if r.events == nil {
		return false
	}

	r.livePublishMu.Lock()
	defer r.livePublishMu.Unlock()

	r.liveMu.Lock()
	if len(r.liveQueue) == 0 && len(r.liveEmotes) == 0 {
		r.liveMu.Unlock()
		return false
	}

	var batch []Message
	if len(r.liveQueue) > 0 {
		n := len(r.liveQueue)
		if n > r.liveBatchMax {
			n = r.liveBatchMax
		}
		batch = make([]Message, n)
		copy(batch, r.liveQueue[:n])
		if n == len(r.liveQueue) {
			r.liveQueue = nil
		} else {
			remaining := make([]Message, len(r.liveQueue)-n)
			copy(remaining, r.liveQueue[n:])
			r.liveQueue = remaining
		}
	}
	emotes := r.liveEmotes
	r.liveEmotes = nil
	r.liveLastPublish = time.Now()
	r.liveMu.Unlock()

	r.publishLiveBatch(batch, emotes)
	return true
}

func (r *LiveRecorder) flushAllLivePending() {
	for r.flushLiveStep() {
	}
}

func (r *LiveRecorder) publishLiveBatch(msgs []Message, emotes map[string]ManifestEmote) {
	if r.events == nil || (len(msgs) == 0 && len(emotes) == 0) {
		return
	}
	if msgs == nil {
		msgs = []Message{}
	}
	archiveID := r.archiveID.String()
	r.events.Publish(events.TopicChat, events.Event{
		Type:  events.ChatMessages,
		Scope: map[string]string{"archive_id": archiveID},
		Data: LiveChatBatch{
			ArchiveID: archiveID,
			Messages:  msgs,
			Emotes:    emotes,
		},
	})
}
