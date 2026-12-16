package transcode

import "errors"

// Typed sentinel errors for permanent transcode and sprite generation failures,
// classified via errors.Is in classifyTranscodeError without substring matching.
var (
	ErrResolutionInvariant    = errors.New("transcode: violates 1080p source invariant")
	ErrEmptySegmentIndex      = errors.New("transcode: empty segment index")
	ErrMissingInitKey         = errors.New("transcode: missing init_key")
	ErrInvalidDuration        = errors.New("transcode: invalid total duration")
	ErrZeroChunks             = errors.New("transcode: produced zero chunks")
	ErrMissingSegmentIndexKey = errors.New("transcode: missing source segment_index_key")
)
