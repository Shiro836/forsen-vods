package chat

import (
	"sort"
	"strconv"
	"strings"
)

// IRCMessage represents a parsed IRCv3 wire message.
type IRCMessage struct {
	Tags     map[string]string
	Prefix   string
	Command  string
	Params   []string
	Trailing string
}

// Nick extracts the sender nickname from the IRC prefix (e.g. "user!user@user.tmi.twitch.tv" -> "user").
func (m *IRCMessage) Nick() string {
	if m == nil || m.Prefix == "" {
		return ""
	}
	if idx := strings.IndexByte(m.Prefix, '!'); idx >= 0 {
		return m.Prefix[:idx]
	}
	return m.Prefix
}

// ParseIRCLine parses a single IRCv3 line of the form:
//
//	[@tags] [:prefix] COMMAND [params...] [:trailing]
//
// Returns nil for empty/whitespace-only lines.
func ParseIRCLine(line string) *IRCMessage {
	line = strings.TrimRight(line, "\r\n")
	if strings.TrimSpace(line) == "" {
		return nil
	}

	msg := &IRCMessage{}
	rest := line

	// 1. Optional IRCv3 tags: @k1=v1;k2=v2
	if strings.HasPrefix(rest, "@") {
		sp := strings.IndexByte(rest, ' ')
		if sp < 0 {
			return nil
		}
		rawTags := rest[1:sp]
		rest = strings.TrimLeft(rest[sp+1:], " ")
		if rawTags != "" {
			pairs := strings.Split(rawTags, ";")
			msg.Tags = make(map[string]string, len(pairs))
			for _, pair := range pairs {
				if pair == "" {
					continue
				}
				if eq := strings.IndexByte(pair, '='); eq >= 0 {
					key := pair[:eq]
					val := unescapeIRCTagValue(pair[eq+1:])
					msg.Tags[key] = val
				} else {
					msg.Tags[pair] = ""
				}
			}
		}
	}

	// 2. Optional prefix: :nick!user@host
	if strings.HasPrefix(rest, ":") {
		sp := strings.IndexByte(rest, ' ')
		if sp < 0 {
			return nil
		}
		msg.Prefix = rest[1:sp]
		rest = strings.TrimLeft(rest[sp+1:], " ")
	}

	if rest == "" {
		return nil
	}

	// 3. Command
	if sp := strings.IndexByte(rest, ' '); sp >= 0 {
		msg.Command = rest[:sp]
		rest = strings.TrimLeft(rest[sp+1:], " ")
	} else {
		msg.Command = rest
		return msg
	}

	// 4. Params and optional :trailing
	for rest != "" {
		if strings.HasPrefix(rest, ":") {
			msg.Trailing = rest[1:]
			break
		}
		if sp := strings.IndexByte(rest, ' '); sp >= 0 {
			msg.Params = append(msg.Params, rest[:sp])
			rest = strings.TrimLeft(rest[sp+1:], " ")
		} else {
			msg.Params = append(msg.Params, rest)
			break
		}
	}

	return msg
}

// unescapeIRCTagValue decodes IRCv3 message tag escape sequences in a single pass.
// Per IRCv3 spec: \: -> ;, \s -> space, \\ -> \, \r -> CR, \n -> LF.
func unescapeIRCTagValue(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		i++
		if i >= len(s) {
			break // Trailing lone backslash is dropped per IRCv3 spec.
		}
		switch s[i] {
		case ':':
			b.WriteByte(';')
		case 's':
			b.WriteByte(' ')
		case '\\':
			b.WriteByte('\\')
		case 'r':
			b.WriteByte('\r')
		case 'n':
			b.WriteByte('\n')
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// ParseBadgesTag parses a Twitch IRC badges tag (e.g. "subscriber/36,moderator/1") into a slice.
func ParseBadgesTag(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ParseTwitchEmotesTag parses a Twitch IRC emotes tag such as
// "25:0-4,12-16/1902:6-10" into a sorted slice of TwitchEmotePos.
func ParseTwitchEmotesTag(raw string) []TwitchEmotePos {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	groups := strings.Split(raw, "/")
	out := make([]TwitchEmotePos, 0, len(groups))
	for _, group := range groups {
		colon := strings.IndexByte(group, ':')
		if colon <= 0 || colon >= len(group)-1 {
			continue
		}
		id := strings.TrimSpace(group[:colon])
		if id == "" {
			continue
		}
		ranges := strings.Split(group[colon+1:], ",")
		for _, r := range ranges {
			dash := strings.IndexByte(r, '-')
			if dash <= 0 || dash >= len(r)-1 {
				continue
			}
			start, err1 := strconv.Atoi(r[:dash])
			end, err2 := strconv.Atoi(r[dash+1:])
			if err1 != nil || err2 != nil || start < 0 || end < start {
				continue
			}
			out = append(out, TwitchEmotePos{
				Start: start,
				End:   end,
				ID:    id,
			})
		}
	}
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Start != out[j].Start {
			return out[i].Start < out[j].Start
		}
		return out[i].End < out[j].End
	})
	return out
}

// IRCMessageToChatMessage converts a parsed PRIVMSG or USERNOTICE IRCMessage into a
// replay wire Message anchored at offsetMS. Returns (msg, true) for chat messages or
// (zero, false) for non-chat IRC commands.
func IRCMessageToChatMessage(irc *IRCMessage, offsetMS int64) (Message, bool) {
	if irc == nil {
		return Message{}, false
	}
	if offsetMS < 0 {
		offsetMS = 0
	}

	switch irc.Command {
	case "PRIVMSG":
		text := irc.Trailing
		msgType := ""
		if strings.HasPrefix(text, "\x01ACTION ") && strings.HasSuffix(text, "\x01") {
			text = text[len("\x01ACTION ") : len(text)-1]
			msgType = "action"
		}
		user := irc.Tags["display-name"]
		if user == "" {
			user = irc.Nick()
		}
		return Message{
			ID:           irc.Tags["id"],
			OffsetMS:     offsetMS,
			UserID:       strings.TrimSpace(irc.Tags["user-id"]),
			User:         user,
			Color:        irc.Tags["color"],
			Badges:       ParseBadgesTag(irc.Tags["badges"]),
			Text:         text,
			TwitchEmotes: ParseTwitchEmotesTag(irc.Tags["emotes"]),
			Type:         msgType,
		}, true

	case "USERNOTICE":
		user := irc.Tags["display-name"]
		if user == "" {
			user = irc.Tags["login"]
		}
		if user == "" {
			user = irc.Nick()
		}
		msgType := irc.Tags["msg-id"]
		if msgType == "" {
			msgType = "usernotice"
		}
		return Message{
			ID:           irc.Tags["id"],
			OffsetMS:     offsetMS,
			UserID:       strings.TrimSpace(irc.Tags["user-id"]),
			User:         user,
			Color:        irc.Tags["color"],
			Badges:       ParseBadgesTag(irc.Tags["badges"]),
			Text:         irc.Trailing,
			TwitchEmotes: ParseTwitchEmotesTag(irc.Tags["emotes"]),
			Type:         msgType,
			SystemMsg:    irc.Tags["system-msg"],
		}, true

	default:
		return Message{}, false
	}
}
