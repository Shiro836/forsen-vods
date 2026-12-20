package mediautil

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// DefaultStderrLimit caps the captured FFmpeg/FFprobe stderr tail included in errors.
const DefaultStderrLimit = 8192

// RunFFmpeg executes an FFmpeg command and returns a wrapped error containing
// the bounded final 8 KiB of stderr output on failure. Extra environment entries
// ("KEY=VALUE") are merged via SetEnvVar so keys like CUDA_VISIBLE_DEVICES are
// never duplicated.
func RunFFmpeg(ctx context.Context, bin string, args []string, extraEnv ...string) error {
	return RunFFmpegToWriter(ctx, bin, args, nil, extraEnv...)
}

// RunFFmpegToWriter executes an FFmpeg command streaming stdout into out (when non-nil)
// and returning a wrapped error containing the bounded final 8 KiB of stderr on failure.
func RunFFmpegToWriter(ctx context.Context, bin string, args []string, out io.Writer, extraEnv ...string) error {
	if strings.TrimSpace(bin) == "" {
		bin = "ffmpeg"
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	if len(extraEnv) > 0 {
		env := os.Environ()
		for _, kv := range extraEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				env = SetEnvVar(env, k, v)
			} else if strings.TrimSpace(kv) != "" {
				env = append(env, kv)
			}
		}
		cmd.Env = env
	}
	if out != nil {
		cmd.Stdout = out
	}

	stderr := &tailBuffer{limit: DefaultStderrLimit}
	cmd.Stderr = stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("%s failed: %w: %s", bin, err, msg)
		}
		return fmt.Errorf("%s failed: %w", bin, err)
	}
	return nil
}

// SetEnvVar returns a copy of environ with key set to value, replacing any
// existing occurrences of key (deduplicating repeated entries) or appending it
// if absent.
func SetEnvVar(environ []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(environ)+1)
	replaced := false
	for _, kv := range environ {
		if strings.HasPrefix(kv, prefix) {
			if !replaced {
				out = append(out, prefix+value)
				replaced = true
			}
			continue
		}
		out = append(out, kv)
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
}

// FormatSecondsArg formats milliseconds as a fixed 3-decimal seconds argument
// suitable for FFmpeg -ss and -t flags.
func FormatSecondsArg(ms int64) string {
	return strconv.FormatFloat(float64(ms)/1000.0, 'f', 3, 64)
}

// TruncateError caps an error message string at maxLen bytes when maxLen > 0.
func TruncateError(msg string, maxLen int) string {
	if maxLen <= 0 || len(msg) <= maxLen {
		return msg
	}
	return msg[:maxLen]
}

// tailBuffer retains only the final limit bytes written to it so verbose
// FFmpeg/FFprobe stderr output never grows unbounded in memory.
type tailBuffer struct {
	limit int
	buf   bytes.Buffer
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if t.limit <= 0 {
		return n, nil
	}
	if len(p) >= t.limit {
		t.buf.Reset()
		_, _ = t.buf.Write(p[len(p)-t.limit:])
		return n, nil
	}
	excess := t.buf.Len() + len(p) - t.limit
	if excess > 0 {
		t.buf.Next(excess)
	}
	_, _ = t.buf.Write(p)
	return n, nil
}

func (t *tailBuffer) String() string {
	return t.buf.String()
}
