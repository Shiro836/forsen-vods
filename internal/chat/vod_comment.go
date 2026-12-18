package chat

import (
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// ConvertVODComment converts a Twitch GQL VODComment into the canonical replay wire Message
// along with any native Twitch emote references encountered in its fragments.
func ConvertVODComment(c twitch.VODComment) (Message, []twitchEmoteRef) {
	offsetMS := c.OffsetMS
	if offsetMS == 0 && c.ContentOffsetSeconds > 0 {
		offsetMS = int64(c.ContentOffsetSeconds) * 1000
	}
	if offsetMS < 0 {
		offsetMS = 0
	}

	user := strings.TrimSpace(c.CommenterDisplayName)
	if user == "" {
		user = strings.TrimSpace(c.CommenterLogin)
	}
	if user == "" {
		user = "deleted_user"
	}

	var badges []string
	if len(c.Badges) > 0 {
		badges = make([]string, 0, len(c.Badges))
		for _, b := range c.Badges {
			setID := strings.TrimSpace(b.SetID)
			if setID == "" {
				continue
			}
			ver := strings.TrimSpace(b.Version)
			if ver == "" {
				ver = "1"
			}
			badges = append(badges, setID+"/"+ver)
		}
		if len(badges) == 0 {
			badges = nil
		}
	}

	var (
		text      string
		emotes    []TwitchEmotePos
		emoteRefs []twitchEmoteRef
	)
	if len(c.Fragments) > 0 {
		var b strings.Builder
		runePos := 0
		for _, frag := range c.Fragments {
			runeLen := utf8.RuneCountInString(frag.Text)
			if frag.EmoteID != "" && runeLen > 0 {
				emotes = append(emotes, TwitchEmotePos{
					Start: runePos,
					End:   runePos + runeLen - 1,
					ID:    frag.EmoteID,
				})
				emoteRefs = append(emoteRefs, twitchEmoteRef{
					id:   frag.EmoteID,
					code: frag.Text,
				})
			}
			b.WriteString(frag.Text)
			runePos += runeLen
		}
		text = b.String()
	} else {
		text = c.Body
	}

	id := c.ID
	if id == "" {
		id = uuid.NewString()
	}

	return Message{
		ID:           id,
		OffsetMS:     offsetMS,
		UserID:       strings.TrimSpace(c.CommenterID),
		User:         user,
		Color:        c.UserColor,
		Badges:       badges,
		Text:         text,
		TwitchEmotes: emotes,
	}, emoteRefs
}
