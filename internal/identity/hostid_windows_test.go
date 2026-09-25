// Copyright (c) Roman Atachiants and contributors. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root

//go:build windows

package identity

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRegistryFailures(t *testing.T) {
	for _, test := range []struct {
		name  string
		path  string
		value string
	}{
		{name: "invalid key path", path: "bad\x00path", value: machineIDValue},
		{name: "missing key", path: `SOFTWARE\Kelindar\Missing`, value: machineIDValue},
		{name: "invalid value name", path: machineIDKey, value: "bad\x00name"},
		{name: "missing value", path: machineIDKey, value: "KelindarMissingValue"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := readRegistryMachineID(test.path, test.value)
			assert.Error(t, err)
		})
	}
}

func TestParseMachineGUID(t *testing.T) {
	const guid = "01234567-89ab-cdef-0123-456789abcdef"
	id, err := parseMachineGUID(guid)
	require.NoError(t, err)
	assert.Equal(t, guid, id)
	_, err = parseMachineGUID("invalid")
	assert.Error(t, err)
}
