// Copyright (c) Roman Atachiants and contributors. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root

package identity

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/zeebo/xxh3"
)

var (
	once sync.Once
	host uint32
	pid  = processID()
)

func processID() int {
	cpuset, err := os.ReadFile("/proc/self/cpuset")
	return processIDFrom(os.Getpid(), cpuset, err)
}

func processIDFrom(id int, cpuset []byte, err error) int {
	if err == nil && len(cpuset) > 1 {
		id ^= int(crc32.ChecksumIEEE(cpuset))
	}
	return id
}

// machineID packs the machine and process IDs into one 64-bit replica ID.
func machineID() uint64 {
	once.Do(func() { host = readMachineID() })
	return uint64(host&0x7fffffff)<<32 | uint64(uint32(pid))
}

// New returns a compact, URL-safe ID with 128 bits of random uniqueness.
func New() (string, error) {
	var id [16]byte
	if _, err := io.ReadFull(rand.Reader, id[:]); err != nil {
		return "", err
	}
	// Mixing in the replica ID preserves the full 128 random bits.
	binary.BigEndian.PutUint64(id[:8], binary.BigEndian.Uint64(id[:8])^machineID())
	return base64.RawURLEncoding.EncodeToString(id[:]), nil
}

// Valid reports whether id is safe to use as one path component.
func Valid(id string) bool {
	return id != "" && id != "." && id != ".." && !strings.ContainsAny(id, "/\\")
}

func readMachineID() uint32 {
	return machineIDFrom(readPlatformMachineID, os.Hostname, rand.Reader)
}

func machineIDFrom(platformID, hostname func() (string, error), entropy io.Reader) uint32 {
	var id [4]byte
	value, err := platformID()
	if err != nil || value == "" {
		value, err = hostname()
	}
	switch {
	case err == nil && value != "":
		binary.BigEndian.PutUint32(id[:], uint32(xxh3.HashString(value)))
	default:
		if _, err := io.ReadFull(entropy, id[:]); err != nil {
			return uint32(os.Getpid()) & 0x7fffffff
		}
	}
	return binary.BigEndian.Uint32(id[:]) & 0x7fffffff
}
