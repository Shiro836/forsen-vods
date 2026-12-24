//go:build !unix

package reaper

func isProcessAlive(_ int) bool {
	return false
}
