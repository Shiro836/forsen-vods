package querydsl

import "fmt"

// ValueType identifies the static type of a field, literal, or expression.
type ValueType string

const (
	TypeInt    ValueType = "int"
	TypeFloat  ValueType = "float"
	TypeString ValueType = "string"
	TypeBool   ValueType = "bool"
	TypeDate   ValueType = "date"
)

// Registered entity names.
const (
	EntityLink    = "link"
	EntityChapter = "chapter"
)

// FieldSpec describes a queryable field and its backing PostgreSQL expression.
type FieldSpec struct {
	Name        string
	Type        ValueType
	SQLExpr     string
	Description string
}

// FuncArgSpec describes a single typed argument of a DSL function.
type FuncArgSpec struct {
	Name string
	Type ValueType
}

// FuncSpec describes a queryable DSL function and its SQL template builder.
type FuncSpec struct {
	Name        string
	Args        []FuncArgSpec
	ReturnType  ValueType
	Signature   string
	Description string
	// BuildSQL builds a parameterized Squirrel-compatible SQL snippet using `?`
	// placeholders (never raw `$N` or PostgreSQL JSONB `?` operators).
	BuildSQL func(args []any) (string, []any, error)
}

// Schema defines the allowed fields and functions for an entity.
type Schema struct {
	Entity      string
	Summary     string
	FieldOrder  []string
	Fields      map[string]FieldSpec
	FuncOrder   []string
	Functions   map[string]FuncSpec
	Examples    []string
}

// FieldDoc is a UI-friendly description of a field for the Admin AST Playground.
type FieldDoc struct {
	Name        string    `json:"name"`
	Type        ValueType `json:"type"`
	Description string    `json:"description"`
}

// FuncArgDoc is a UI-friendly description of a function parameter.
type FuncArgDoc struct {
	Name string    `json:"name"`
	Type ValueType `json:"type"`
}

// FuncDoc is a UI-friendly description of a DSL function.
type FuncDoc struct {
	Name        string       `json:"name"`
	Args        []FuncArgDoc `json:"args"`
	ReturnType  ValueType    `json:"return_type"`
	Signature   string       `json:"signature"`
	Description string       `json:"description"`
}

// LiteralNote documents literal syntax and suffix conventions for UI help panels.
type LiteralNote struct {
	Category string `json:"category"`
	Syntax   string `json:"syntax"`
	Note     string `json:"note"`
}

// SchemaDoc is the full documentation payload for an entity schema.
type SchemaDoc struct {
	Entity    string        `json:"entity"`
	Summary   string        `json:"summary"`
	Fields    []FieldDoc    `json:"fields"`
	Functions []FuncDoc     `json:"functions"`
	Operators []string      `json:"operators"`
	Literals  []LiteralNote `json:"literals"`
	Examples  []string      `json:"examples"`
}

var defaultOperators = []string{
	"&& / AND",
	"|| / OR",
	"! / NOT",
	"==",
	"!=",
	"<",
	"<=",
	">",
	">=",
	"in",
	"not in",
	"contains",
	"startswith",
}

var defaultLiteralNotes = []LiteralNote{
	{
		Category: "Numbers",
		Syntax:   "100000, 100k, 1.5m, 2b, 0.15",
		Note:     "Case-insensitive SI multipliers k (1,000), m (1,000,000), and b (1,000,000,000) scale numeric counts.",
	},
	{
		Category: "Durations",
		Syntax:   "500ms, 30s, 5min, 2h",
		Note:     "Durations compile to milliseconds (int). Use min (not m) for minutes so m stays unambiguous for millions.",
	},
	{
		Category: "Strings",
		Syntax:   `"forsen", 'LULE'`,
		Note:     `Single- or double-quoted strings with \\, \", \', \n, \t escapes.`,
	},
	{
		Category: "Dates",
		Syntax:   `"2026-01-01", "2026-01-01T12:00:00Z"`,
		Note:     "ISO-8601 date or RFC3339 timestamp strings are automatically coerced when compared to date fields.",
	},
	{
		Category: "Booleans",
		Syntax:   "true, false",
		Note:     "Boolean fields and predicates can be used directly (e.g. available && !muted) or compared with == / !=.",
	},
	{
		Category: "Lists",
		Syntax:   `["finished", "overtime"], [100k, 500k]`,
		Note:     "Used on the right-hand side of in / not in (up to 64 items).",
	},
}

var entityOrder = []string{EntityLink, EntityChapter}

var schemas = map[string]*Schema{
	EntityLink:    buildLinkSchema(),
	EntityChapter: buildChapterSchema(),
}

// LookupSchema returns the registered schema for entity.
func LookupSchema(entity string) (*Schema, bool) {
	s, ok := schemas[entity]
	return s, ok
}

// DescribeSchema returns UI documentation for a registered entity schema.
// Returns an empty SchemaDoc if the entity is unknown.
func DescribeSchema(entity string) SchemaDoc {
	s, ok := schemas[entity]
	if !ok {
		return SchemaDoc{}
	}
	return schemaToDoc(s)
}

// SchemaDocs returns UI documentation for all registered entity schemas in canonical order.
func SchemaDocs() []SchemaDoc {
	out := make([]SchemaDoc, 0, len(entityOrder))
	for _, name := range entityOrder {
		if s, ok := schemas[name]; ok {
			out = append(out, schemaToDoc(s))
		}
	}
	return out
}

func schemaToDoc(s *Schema) SchemaDoc {
	fields := make([]FieldDoc, 0, len(s.FieldOrder))
	for _, name := range s.FieldOrder {
		f := s.Fields[name]
		fields = append(fields, FieldDoc{
			Name:        f.Name,
			Type:        f.Type,
			Description: f.Description,
		})
	}

	funcs := make([]FuncDoc, 0, len(s.FuncOrder))
	for _, name := range s.FuncOrder {
		fn := s.Functions[name]
		args := make([]FuncArgDoc, len(fn.Args))
		for i, a := range fn.Args {
			args[i] = FuncArgDoc{Name: a.Name, Type: a.Type}
		}
		funcs = append(funcs, FuncDoc{
			Name:        fn.Name,
			Args:        args,
			ReturnType:  fn.ReturnType,
			Signature:   fn.Signature,
			Description: fn.Description,
		})
	}

	ops := make([]string, len(defaultOperators))
	copy(ops, defaultOperators)
	lits := make([]LiteralNote, len(defaultLiteralNotes))
	copy(lits, defaultLiteralNotes)
	examples := make([]string, len(s.Examples))
	copy(examples, s.Examples)

	return SchemaDoc{
		Entity:    s.Entity,
		Summary:   s.Summary,
		Fields:    fields,
		Functions: funcs,
		Operators: ops,
		Literals:  lits,
		Examples:  examples,
	}
}

func registerFields(s *Schema, specs []FieldSpec) {
	s.Fields = make(map[string]FieldSpec, len(specs))
	s.FieldOrder = make([]string, 0, len(specs))
	for _, f := range specs {
		s.Fields[f.Name] = f
		s.FieldOrder = append(s.FieldOrder, f.Name)
	}
}

func registerFuncs(s *Schema, specs []FuncSpec) {
	s.Functions = make(map[string]FuncSpec, len(specs))
	s.FuncOrder = make([]string, 0, len(specs))
	for _, fn := range specs {
		s.Functions[fn.Name] = fn
		s.FuncOrder = append(s.FuncOrder, fn.Name)
	}
}

func buildEmoteFuncs(table, alias, fkCol, parentCol string) []FuncSpec {
	return []FuncSpec{
		{
			Name:        "has_emote",
			Args:        []FuncArgSpec{{Name: "code", Type: TypeString}},
			ReturnType:  TypeBool,
			Signature:   "has_emote(code: string) -> bool",
			Description: "True if at least one chatter used the emote",
			BuildSQL: func(args []any) (string, []any, error) {
				if len(args) != 1 {
					return "", nil, fmt.Errorf("has_emote expects 1 arg, got %d", len(args))
				}
				return fmt.Sprintf(
					"EXISTS (SELECT 1 FROM %s %s WHERE %s.%s = %s AND %s.emote_code = ?)",
					table, alias, alias, fkCol, parentCol, alias,
				), []any{args[0]}, nil
			},
		},
		{
			Name:        "emote_users",
			Args:        []FuncArgSpec{{Name: "code", Type: TypeString}},
			ReturnType:  TypeInt,
			Signature:   "emote_users(code: string) -> int",
			Description: "Number of distinct chatters who used the emote",
			BuildSQL: func(args []any) (string, []any, error) {
				if len(args) != 1 {
					return "", nil, fmt.Errorf("emote_users expects 1 arg, got %d", len(args))
				}
				return fmt.Sprintf(
					"COALESCE((SELECT %s.unique_users FROM %s %s WHERE %s.%s = %s AND %s.emote_code = ?), 0)",
					alias, table, alias, alias, fkCol, parentCol, alias,
				), []any{args[0]}, nil
			},
		},
		{
			Name:        "emote_share",
			Args:        []FuncArgSpec{{Name: "code", Type: TypeString}},
			ReturnType:  TypeFloat,
			Signature:   "emote_share(code: string) -> float",
			Description: "Fraction of unique chatters who used the emote (0.0 to 1.0)",
			BuildSQL: func(args []any) (string, []any, error) {
				if len(args) != 1 {
					return "", nil, fmt.Errorf("emote_share expects 1 arg, got %d", len(args))
				}
				return fmt.Sprintf(
					"COALESCE((SELECT %s.share::float8 FROM %s %s WHERE %s.%s = %s AND %s.emote_code = ?), 0.0)",
					alias, table, alias, alias, fkCol, parentCol, alias,
				), []any{args[0]}, nil
			},
		},
		{
			Name:        "emote_lift",
			Args:        []FuncArgSpec{{Name: "code", Type: TypeString}},
			ReturnType:  TypeFloat,
			Signature:   "emote_lift(code: string) -> float",
			Description: "Emote usage lift relative to baseline frequency",
			BuildSQL: func(args []any) (string, []any, error) {
				if len(args) != 1 {
					return "", nil, fmt.Errorf("emote_lift expects 1 arg, got %d", len(args))
				}
				return fmt.Sprintf(
					"COALESCE((SELECT %s.lift::float8 FROM %s %s WHERE %s.%s = %s AND %s.emote_code = ?), 0.0)",
					alias, table, alias, alias, fkCol, parentCol, alias,
				), []any{args[0]}, nil
			},
		},
		{
			Name: "emote_top",
			Args: []FuncArgSpec{
				{Name: "code", Type: TypeString},
				{Name: "n", Type: TypeInt},
			},
			ReturnType:  TypeBool,
			Signature:   "emote_top(code: string, n: int) -> bool",
			Description: "True if the emote appears in the top N distinctive emotes",
			BuildSQL: func(args []any) (string, []any, error) {
				if len(args) != 2 {
					return "", nil, fmt.Errorf("emote_top expects 2 args, got %d", len(args))
				}
				return fmt.Sprintf(
					"EXISTS (SELECT 1 FROM %s %s WHERE %s.%s = %s AND %s.emote_code = ? AND %s.rank <= ?)",
					table, alias, alias, fkCol, parentCol, alias, alias,
				), []any{args[0], args[1]}, nil
			},
		},
	}
}

func buildLinkSchema() *Schema {
	s := &Schema{
		Entity:  EntityLink,
		Summary: "Filter watched links with video metadata, archive availability, and chat signal metrics.",
		Examples: []string{
			`available && !muted && views >= 100k && duration_ms >= 30s`,
			`has_signals && outcome == "finished" && emote_share("LULE") >= 0.15`,
			`has_emote("Aware") && emote_top("Aware", 3) && date >= "2026-01-01"`,
			`channel contains "forsen" && watched_ms >= 2min && outcome in ["finished", "overtime"]`,
		},
	}

	registerFields(s, []FieldSpec{
		// Int fields
		{Name: "views", Type: TypeInt, SQLExpr: "l.yt_view_count", Description: "YouTube view count"},
		{Name: "duration_ms", Type: TypeInt, SQLExpr: "l.yt_duration_ms", Description: "Video duration in milliseconds"},
		{Name: "watched_ms", Type: TypeInt, SQLExpr: "l.watched_ms", Description: "Watch duration in milliseconds"},
		{Name: "effective_rem_ms", Type: TypeInt, SQLExpr: "COALESCE(s.effective_rem_ms, 0)", Description: "Effective remaining duration in milliseconds"},
		{Name: "yt_start_sec", Type: TypeInt, SQLExpr: "l.yt_start_sec", Description: "YouTube playback start offset in seconds"},
		{Name: "start_ms", Type: TypeInt, SQLExpr: "l.start_ms", Description: "Link start timestamp in the VOD (ms)"},
		{Name: "end_ms", Type: TypeInt, SQLExpr: "l.end_ms", Description: "Link end timestamp in the VOD (ms)"},
		{Name: "unique_chatters", Type: TypeInt, SQLExpr: "COALESCE(s.unique_chatters, 0)", Description: "Distinct chatters during the link"},
		{Name: "msg_count", Type: TypeInt, SQLExpr: "COALESCE(s.msg_count, 0)", Description: "Total chat messages during the link"},
		{Name: "peak_10s", Type: TypeInt, SQLExpr: "COALESCE(s.peak_10s_msgs, 0)", Description: "Peak chat messages in any 10-second window"},
		{Name: "peak_clean_msgs", Type: TypeInt, SQLExpr: "COALESCE(s.peak_clean_msgs, 0)", Description: "Peak clean chat messages during the link"},
		{Name: "distinctive_emotes", Type: TypeInt, SQLExpr: "COALESCE(s.distinctive_emote_count, 0)", Description: "Number of distinctive top emotes"},
		{Name: "chat_chunks", Type: TypeInt, SQLExpr: "a.chat_chunk_count", Description: "Number of archived chat chunks on the VOD"},

		// String fields
		{Name: "title", Type: TypeString, SQLExpr: "l.title", Description: "Video title"},
		{Name: "channel", Type: TypeString, SQLExpr: "l.channel_name", Description: "YouTube channel name"},
		{Name: "youtube_id", Type: TypeString, SQLExpr: "l.youtube_id", Description: "11-character YouTube video ID"},
		{Name: "kind", Type: TypeString, SQLExpr: "l.kind", Description: "Link kind"},
		{Name: "source", Type: TypeString, SQLExpr: "l.source", Description: "Link extraction source"},
		{Name: "tag", Type: TypeString, SQLExpr: "l.tag", Description: "Optional link tag"},
		{Name: "outcome", Type: TypeString, SQLExpr: "COALESCE(s.outcome, 'unknown')", Description: "Watch outcome classification"},
		{Name: "archive_title", Type: TypeString, SQLExpr: "a.title", Description: "Parent VOD title"},
		{Name: "archive_id", Type: TypeString, SQLExpr: "a.id::text", Description: "Parent VOD archive UUID"},

		// Bool fields
		{Name: "ready", Type: TypeBool, SQLExpr: "(a.status = 'ready')", Description: "Whether the parent VOD status is ready"},
		{Name: "has_views", Type: TypeBool, SQLExpr: "(l.yt_view_count IS NOT NULL)", Description: "Whether YouTube view count is populated"},
		{Name: "muted", Type: TypeBool, SQLExpr: "COALESCE(s.is_muted, FALSE)", Description: "Whether the link segment is muted"},
		{Name: "has_signals", Type: TypeBool, SQLExpr: "(s.link_id IS NOT NULL)", Description: "Whether chat/watch signals exist"},
		{Name: "has_avatar", Type: TypeBool, SQLExpr: "(l.channel_avatar_key <> '')", Description: "Whether a channel avatar is mirrored"},
		{Name: "has_av1", Type: TypeBool, SQLExpr: "(a.hls_av1_key <> '')", Description: "Whether the parent VOD has AV1 playback"},
		{Name: "has_chat", Type: TypeBool, SQLExpr: "(a.chat_chunk_count > 0)", Description: "Whether the parent VOD has archived chat"},
		{Name: "available", Type: TypeBool, SQLExpr: "(l.channel_url <> '' AND l.yt_duration_ms > 0)", Description: "Whether YouTube video metadata is available"},

		// Date/Time fields
		{Name: "date", Type: TypeDate, SQLExpr: "a.started_at", Description: "Parent stream start timestamp (UTC)"},
	})

	registerFuncs(s, buildEmoteFuncs("link_emote_stats", "les", "link_id", "l.id"))

	return s
}

func buildChapterSchema() *Schema {
	s := &Schema{
		Entity:  EntityChapter,
		Summary: "Filter VOD game chapters with duration, box art, chat signals, and archive availability.",
		Examples: []string{
			`game == "Minecraft" && duration_ms >= 30min && has_av1`,
			`game not in ["Just Chatting", "Games + Demos"] && has_chat && has_box_art`,
			`title contains "speedrun" && date >= "2025-01-01" && duration_ms >= 1h`,
			`ready && !muted && has_signals && emote_lift("forsenSmug") >= 2.0`,
		},
	}

	registerFields(s, []FieldSpec{
		// Int fields
		{Name: "offset_ms", Type: TypeInt, SQLExpr: "c.offset_ms", Description: "Chapter start offset in the VOD (ms)"},
		{Name: "duration_ms", Type: TypeInt, SQLExpr: "c.duration_ms", Description: "Chapter duration in milliseconds"},
		{Name: "unique_chatters", Type: TypeInt, SQLExpr: "COALESCE(cs.unique_chatters, 0)", Description: "Distinct chatters during the chapter"},
		{Name: "msg_count", Type: TypeInt, SQLExpr: "COALESCE(cs.msg_count, 0)", Description: "Total chat messages during the chapter"},
		{Name: "peak_10s", Type: TypeInt, SQLExpr: "COALESCE(cs.peak_10s_msgs, 0)", Description: "Peak chat messages in any 10-second window"},
		{Name: "peak_clean_msgs", Type: TypeInt, SQLExpr: "COALESCE(cs.peak_clean_msgs, 0)", Description: "Peak clean chat messages during the chapter"},
		{Name: "distinctive_emotes", Type: TypeInt, SQLExpr: "COALESCE(cs.distinctive_emote_count, 0)", Description: "Number of distinctive top emotes"},
		{Name: "chat_chunks", Type: TypeInt, SQLExpr: "a.chat_chunk_count", Description: "Number of archived chat chunks on the VOD"},

		// String fields
		{Name: "game", Type: TypeString, SQLExpr: "c.game_name", Description: "Game or category name"},
		{Name: "game_id", Type: TypeString, SQLExpr: "c.game_id", Description: "Twitch game ID"},
		{Name: "title", Type: TypeString, SQLExpr: "c.title", Description: "Chapter stream title"},
		{Name: "archive_title", Type: TypeString, SQLExpr: "a.title", Description: "Parent VOD title"},
		{Name: "archive_id", Type: TypeString, SQLExpr: "a.id::text", Description: "Parent VOD archive UUID"},

		// Bool fields
		{Name: "ready", Type: TypeBool, SQLExpr: "(a.status = 'ready')", Description: "Whether the parent VOD status is ready"},
		{Name: "muted", Type: TypeBool, SQLExpr: "COALESCE(cs.is_muted, FALSE)", Description: "Whether the chapter segment is muted"},
		{Name: "has_signals", Type: TypeBool, SQLExpr: "(cs.chapter_id IS NOT NULL)", Description: "Whether chat/chapter signals exist"},
		{Name: "has_av1", Type: TypeBool, SQLExpr: "(a.hls_av1_key <> '')", Description: "Whether the parent VOD has AV1 playback"},
		{Name: "has_chat", Type: TypeBool, SQLExpr: "(a.chat_chunk_count > 0)", Description: "Whether the parent VOD has archived chat"},
		{Name: "has_box_art", Type: TypeBool, SQLExpr: "(c.box_art_url <> '')", Description: "Whether the chapter has game box art"},

		// Date/Time fields
		{Name: "date", Type: TypeDate, SQLExpr: "a.started_at", Description: "Parent stream start timestamp (UTC)"},
	})

	registerFuncs(s, buildEmoteFuncs("chapter_emote_stats", "ces", "chapter_id", "c.id"))
	return s
}
