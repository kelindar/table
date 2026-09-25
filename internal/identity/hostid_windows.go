// Copyright (c) Roman Atachiants and contributors. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root
//
// Portions adapted from github.com/rs/xid.

//go:build windows

package identity

import (
	"fmt"
	"syscall"
	"unsafe"
)

const (
	machineIDKey   = `SOFTWARE\Microsoft\Cryptography`
	machineIDValue = "MachineGuid"
)

func readPlatformMachineID() (string, error) {
	return readRegistryMachineID(machineIDKey, machineIDValue)
}

func readRegistryMachineID(path, valueName string) (string, error) {
	key, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return "", fmt.Errorf("identity: read registry key: %w", err)
	}

	var handle syscall.Handle
	if err := syscall.RegOpenKeyEx(syscall.HKEY_LOCAL_MACHINE, key, 0, syscall.KEY_READ|syscall.KEY_WOW64_64KEY, &handle); err != nil {
		return "", err
	}
	defer func() { _ = syscall.RegCloseKey(handle) }()

	name, err := syscall.UTF16PtrFromString(valueName)
	if err != nil {
		return "", fmt.Errorf("identity: read machine GUID: %w", err)
	}
	var value [74]uint16
	size := uint32(len(value))
	var valueType uint32
	if err := syscall.RegQueryValueEx(handle, name, nil, &valueType, (*byte)(unsafe.Pointer(&value[0])), &size); err != nil {
		return "", err
	}
	return parseMachineGUID(syscall.UTF16ToString(value[:]))
}

func parseMachineGUID(id string) (string, error) {
	if len(id) != 36 {
		return "", fmt.Errorf("identity: invalid host ID %q", id)
	}
	return id, nil
}
