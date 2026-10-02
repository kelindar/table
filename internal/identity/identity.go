// Copyright (c) Roman Atachiants and contributors. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root

package identity

import (
	"crypto/rand"
	"encoding/base64"
	"io"
	"strings"
)

// New returns a compact, URL-safe ID with 128 bits of random uniqueness.
func New() (string, error) {
	var id [16]byte
	if _, err := io.ReadFull(rand.Reader, id[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(id[:]), nil
}

// Valid reports whether id is safe to use as one path component.
func Valid(id string) bool {
	return id != "" && id != "." && id != ".." && !strings.ContainsAny(id, "/\\")
}
