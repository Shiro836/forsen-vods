package transcode

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

const bundleTokenDomain = "forsen-vods:av1-bundle:v1:"

var (
	ErrBundleTokenInvalid = errors.New("transcode: invalid remote bundle token")
	ErrBundleTokenExpired = errors.New("transcode: expired remote bundle token")
)

// SignBundleToken creates a short-lived HMAC-SHA256 bearer token scoped strictly
// to uploading the AV1 bundle for a single archiveID.
func SignBundleToken(secret string, archiveID uuid.UUID, expiresAt time.Time) (string, error) {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return "", errors.New("transcode: bundle token secret is required")
	}
	if archiveID == uuid.Nil {
		return "", errors.New("transcode: archiveID is required")
	}
	expStr := strconv.FormatInt(expiresAt.UTC().Unix(), 10)
	sig := computeBundleTokenMAC(secret, archiveID, expStr)
	return expStr + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// VerifyBundleToken validates a token issued by SignBundleToken for archiveID at time now.
func VerifyBundleToken(secret, token string, archiveID uuid.UUID, now time.Time) error {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return errors.New("transcode: bundle token secret is not configured")
	}
	if archiveID == uuid.Nil {
		return ErrBundleTokenInvalid
	}
	expStr, sigB64, ok := strings.Cut(strings.TrimSpace(token), ".")
	if !ok || expStr == "" || sigB64 == "" {
		return ErrBundleTokenInvalid
	}
	expUnix, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil {
		return ErrBundleTokenInvalid
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return ErrBundleTokenInvalid
	}
	wantSig := computeBundleTokenMAC(secret, archiveID, expStr)
	if !hmac.Equal(gotSig, wantSig) {
		return ErrBundleTokenInvalid
	}
	if now.UTC().Unix() > expUnix {
		return fmt.Errorf("%w: expired at %s", ErrBundleTokenExpired, time.Unix(expUnix, 0).UTC().Format(time.RFC3339))
	}
	return nil
}

func computeBundleTokenMAC(secret string, archiveID uuid.UUID, expStr string) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(bundleTokenDomain))
	mac.Write([]byte(archiveID.String()))
	mac.Write([]byte(":"))
	mac.Write([]byte(expStr))
	return mac.Sum(nil)
}
