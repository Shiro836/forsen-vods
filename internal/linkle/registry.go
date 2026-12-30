package linkle

// DefaultPlugins returns all built-in game plugins in display order.
func DefaultPlugins() []GamePlugin {
	return []GamePlugin{
		NewForsGuesser(),
		NewLinkle(),
		NewLinkGrid(),
		NewEmotle(),
		NewRankle(),
		NewHearTheChat(),
	}
}
