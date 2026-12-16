package main

import (
	"bytes"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// macKeychain keeps the key in the login keychain through the security tool. The
// key is written through security's interactive mode on its standard input, so it
// never appears in a process list.
type macKeychain struct{ tool string }

func osKeyStore() keyStore {
	if p, err := exec.LookPath("security"); err == nil {
		return &macKeychain{tool: p}
	}
	return newFileStore("no keychain tool found")
}

func (k *macKeychain) where() string { return "the macOS keychain" }

func (k *macKeychain) get() (string, error) {
	cmd := exec.Command(k.tool, "find-generic-password", "-s", keyService, "-a", keyAccount, "-w")
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 44 { // errSecItemNotFound
			return "", nil
		}
		return "", fmt.Errorf("reading the keychain: %s", strings.TrimSpace(errb.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

func (k *macKeychain) set(key string) error {
	if !keyShape.MatchString(key) {
		return errors.New("refusing to store a value that is not shaped like a key")
	}
	cmd := exec.Command(k.tool, "-i")
	cmd.Stdin = strings.NewReader(fmt.Sprintf("add-generic-password -U -s %s -a %s -l %q -w %q\n", keyService, keyAccount, "DataSportsAPI CLI key", key))
	var errb bytes.Buffer
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil || strings.TrimSpace(errb.String()) != "" {
		return fmt.Errorf("security: %s", strings.TrimSpace(errb.String()))
	}
	return nil
}

func (k *macKeychain) del() error {
	cmd := exec.Command(k.tool, "delete-generic-password", "-s", keyService, "-a", keyAccount)
	var errb bytes.Buffer
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 44 {
			return nil
		}
		return fmt.Errorf("security: %s", strings.TrimSpace(errb.String()))
	}
	return nil
}
