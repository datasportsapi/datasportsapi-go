package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// secretService keeps the key in the desktop keyring (GNOME Keyring, KWallet)
// through secret-tool, which reads the secret from standard input. Without
// secret-tool (servers, containers) the key goes to a file only the user can read.
type secretService struct{ tool string }

func osKeyStore() keyStore {
	p, err := exec.LookPath("secret-tool")
	switch {
	case err != nil:
		return newFileStore("no keyring: secret-tool is not installed")
	case os.Getenv("DBUS_SESSION_BUS_ADDRESS") == "":
		// A server or an SSH session without a desktop session: no keyring to talk to.
		return newFileStore("no keyring in this session")
	}
	return &secretService{tool: p}
}

func (s *secretService) where() string { return "the desktop keyring" }

func (s *secretService) get() (string, error) {
	cmd := exec.Command(s.tool, "lookup", "service", keyService, "account", keyAccount)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && strings.TrimSpace(errb.String()) == "" {
			return "", nil // nothing stored
		}
		return "", fmt.Errorf("reading the keyring: %s", strings.TrimSpace(errb.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

func (s *secretService) set(key string) error {
	cmd := exec.Command(s.tool, "store", "--label=DataSportsAPI CLI key", "service", keyService, "account", keyAccount)
	cmd.Stdin = strings.NewReader(key)
	var errb bytes.Buffer
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("secret-tool: %s", strings.TrimSpace(errb.String()))
	}
	return nil
}

func (s *secretService) del() error {
	cmd := exec.Command(s.tool, "clear", "service", keyService, "account", keyAccount)
	var errb bytes.Buffer
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil && strings.TrimSpace(errb.String()) != "" {
		return fmt.Errorf("secret-tool: %s", strings.TrimSpace(errb.String()))
	}
	return nil
}
