// Package userauth binds an original Slack author to a native Agently BFF
// session. Agently remains the authority for identity, tokens and permissions.
package userauth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
)

func randomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return "", errors.New("cannot start user sign-in")
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func tokenHash(value string) string {
	h := sha256.Sum256([]byte(value))
	return hex.EncodeToString(h[:])
}
