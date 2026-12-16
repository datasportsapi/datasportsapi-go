package main

import (
	"errors"
	"syscall"
	"unsafe"
)

// winCredentials keeps the key in the Windows Credential Manager (a generic
// credential named "datasportsapi:dsa"), through advapi32 with no extra module.
type winCredentials struct{}

func osKeyStore() keyStore { return winCredentials{} }

func (winCredentials) where() string { return "the Windows Credential Manager" }

var (
	advapi32       = syscall.NewLazyDLL("advapi32.dll")
	procCredWriteW = advapi32.NewProc("CredWriteW")
	procCredReadW  = advapi32.NewProc("CredReadW")
	procCredDelete = advapi32.NewProc("CredDeleteW")
	procCredFree   = advapi32.NewProc("CredFree")
)

const (
	credTypeGeneric         = 1
	credPersistLocalMachine = 2
	errorNotFound           = 1168
)

// credential mirrors CREDENTIALW.
type credential struct {
	Flags              uint32
	Type               uint32
	TargetName         *uint16
	Comment            *uint16
	LastWritten        syscall.Filetime
	CredentialBlobSize uint32
	CredentialBlob     *byte
	Persist            uint32
	AttributeCount     uint32
	Attributes         uintptr
	TargetAlias        *uint16
	UserName           *uint16
}

func target() *uint16 {
	p, _ := syscall.UTF16PtrFromString(keyService + ":" + keyAccount)
	return p
}

func (winCredentials) get() (string, error) {
	var pcred *credential
	r, _, err := procCredReadW.Call(uintptr(unsafe.Pointer(target())), credTypeGeneric, 0, uintptr(unsafe.Pointer(&pcred)))
	if r == 0 {
		if errno, ok := err.(syscall.Errno); ok && errno == errorNotFound {
			return "", nil
		}
		return "", err
	}
	defer procCredFree.Call(uintptr(unsafe.Pointer(pcred)))
	blob := unsafe.Slice(pcred.CredentialBlob, pcred.CredentialBlobSize)
	return string(blob), nil
}

func (winCredentials) set(key string) error {
	if !keyShape.MatchString(key) {
		return errors.New("refusing to store a value that is not shaped like a key")
	}
	user, _ := syscall.UTF16PtrFromString(keyAccount)
	blob := []byte(key)
	c := credential{
		Type:               credTypeGeneric,
		TargetName:         target(),
		CredentialBlobSize: uint32(len(blob)),
		CredentialBlob:     &blob[0],
		Persist:            credPersistLocalMachine,
		UserName:           user,
	}
	r, _, err := procCredWriteW.Call(uintptr(unsafe.Pointer(&c)), 0)
	if r == 0 {
		return err
	}
	return nil
}

func (winCredentials) del() error {
	r, _, err := procCredDelete.Call(uintptr(unsafe.Pointer(target())), credTypeGeneric, 0)
	if r == 0 {
		if errno, ok := err.(syscall.Errno); ok && errno == errorNotFound {
			return nil
		}
		return err
	}
	return nil
}
