package chat

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

var errIRCReconnectRequested = errors.New("chat: twitch IRC RECONNECT requested")

func (r *LiveRecorder) ircReconnectLoop(ctx context.Context) {
	backoff := ircInitialBackoff
	for {
		if ctx.Err() != nil {
			return
		}

		connStart := time.Now()
		err := r.runIRCSession(ctx)
		if ctx.Err() != nil {
			return
		}

		if time.Since(connStart) >= ircStableConnThreshold {
			backoff = ircInitialBackoff
		}

		if errors.Is(err, errIRCReconnectRequested) {
			metrics.ChatLiveReconnectsTotal.WithLabelValues("server_requested").Inc()
			r.logger.Info("chat: twitch IRC requested RECONNECT, reconnecting immediately",
				"channel", r.channelLogin,
			)
			backoff = ircInitialBackoff
			continue
		}

		metrics.ChatLiveReconnectsTotal.WithLabelValues("disconnect").Inc()
		wait := jitterDuration(backoff)
		r.logger.Warn("chat: IRC connection closed, scheduling reconnect",
			"channel", r.channelLogin,
			"backoff", wait,
			"err", err,
		)

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		backoff *= 2
		if backoff > ircMaxBackoff {
			backoff = ircMaxBackoff
		}
	}
}

func (r *LiveRecorder) runIRCSession(ctx context.Context) error {
	dialCtx, cancelDial := context.WithTimeout(ctx, ircDialTimeout)
	conn, _, err := websocket.Dial(dialCtx, r.ircURL, nil)
	cancelDial()
	if err != nil {
		return fmt.Errorf("dial twitch irc %s: %w", r.ircURL, err)
	}
	defer func() {
		_ = conn.Close(websocket.StatusNormalClosure, "closing")
	}()
	conn.SetReadLimit(ircReadLimitBytes)

	nick := randomJustinfanNick()
	handshake := []string{
		"PASS schmoopiie",
		"NICK " + nick,
		"CAP REQ :twitch.tv/tags twitch.tv/commands",
		"JOIN #" + r.channelLogin,
	}
	for _, cmd := range handshake {
		if err := r.writeIRCLine(ctx, conn, cmd); err != nil {
			return fmt.Errorf("irc handshake %q: %w", cmd, err)
		}
	}

	r.logger.Info("chat: connected to Twitch IRC",
		"archive_id", r.archiveID,
		"channel", r.channelLogin,
		"nick", nick,
	)

	for {
		readCtx, cancelRead := context.WithTimeout(ctx, ircReadTimeout)
		_, data, err := conn.Read(readCtx)
		cancelRead()
		if err != nil {
			return fmt.Errorf("read irc frame: %w", err)
		}

		// Twitch IRC over WebSocket frequently batches multiple \r\n-terminated lines per frame.
		lines := strings.Split(string(data), "\n")
		for _, rawLine := range lines {
			ircMsg := ParseIRCLine(rawLine)
			if ircMsg == nil {
				continue
			}

			switch ircMsg.Command {
			case "PING":
				payload := ircMsg.Trailing
				if payload == "" {
					payload = "tmi.twitch.tv"
				}
				if err := r.writeIRCLine(ctx, conn, "PONG :"+payload); err != nil {
					return fmt.Errorf("send PONG: %w", err)
				}
			case "RECONNECT":
				return errIRCReconnectRequested
			case "PRIVMSG", "USERNOTICE":
				offsetMS := r.clock.CurrentOffsetMS()
				chatMsg, ok := IRCMessageToChatMessage(ircMsg, offsetMS)
				if !ok {
					continue
				}
				if chatMsg.ID == "" {
					chatMsg.ID = uuid.NewString()
				}
				r.recordMessage(ctx, chatMsg)
			}
		}
	}
}

func (r *LiveRecorder) writeIRCLine(ctx context.Context, conn *websocket.Conn, line string) error {
	wCtx, cancel := context.WithTimeout(ctx, ircWriteTimeout)
	defer cancel()
	return conn.Write(wCtx, websocket.MessageText, []byte(line+"\r\n"))
}

func randomJustinfanNick() string {
	n, err := rand.Int(rand.Reader, big.NewInt(900000))
	if err != nil {
		return fmt.Sprintf("justinfan%06d", 100000+(time.Now().UnixNano()%900000))
	}
	return fmt.Sprintf("justinfan%06d", 100000+n.Int64())
}

// jitterDuration applies +/-25% random jitter to d.
func jitterDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	quarter := int64(d / 4)
	if quarter <= 0 {
		return d
	}
	n, err := rand.Int(rand.Reader, big.NewInt(quarter*2+1))
	if err != nil {
		return d
	}
	return time.Duration(int64(d) - quarter + n.Int64())
}
