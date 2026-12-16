package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strings"

	datasportsapi "github.com/datasportsapi/datasportsapi-go"
)

// keyStore keeps the API key dsa login saved: the OS keychain where there is one
// (keychain_*.go), else a file only the user can read.
type keyStore interface {
	get() (string, error) // "" when nothing is saved
	set(key string) error
	del() error
	where() string // for messages: "the macOS keychain"
}

// The keychain entry: service and account names (a var so a test can use its own).
var (
	keyService = "datasportsapi"
	keyAccount = "dsa"
)

// keyShape is what a secret key looks like: refused before anything is stored or sent.
var keyShape = regexp.MustCompile(`^[A-Za-z0-9_\-]{16,200}$`)

// login reads a key (--api-key, a pipe, or a prompt), checks it with one request
// and saves it.
func login(ctx context.Context, e *env, g global) error {
	key := strings.TrimSpace(g.apiKey)
	if key == "" {
		k, err := e.readSecret(ctx, "API key (from the dashboard, starts with sk_live_): ")
		if err != nil {
			return err
		}
		key = strings.TrimSpace(k)
	}
	if key == "" {
		return usagef("no key given")
	}
	if !keyShape.MatchString(key) {
		return usagef("that does not look like an API key")
	}
	if strings.HasPrefix(key, "pk_") {
		return usagef("that is a widget key; dsa needs a secret key (sk_live_…)")
	}
	opts := []datasportsapi.Option{datasportsapi.WithAPIKey(key)}
	if g.timeout > 0 {
		opts = append(opts, datasportsapi.WithTimeout(g.timeout))
	}
	c := e.newClient(opts...)
	// One request proves the key: the list of sports, the smallest answer there is.
	// Only a key the API accepted is saved; 402 means a valid key whose trial ended.
	if err := c.Request(ctx, "GET", "/v2/sports", nil, nil, nil); err != nil {
		var api *datasportsapi.APIError
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.As(err, &api) && api.Status == 402:
			fmt.Fprintln(e.stderr, "dsa: the key is valid but its account's free trial has ended; it is saved, and works again once a plan starts.")
		case errors.As(err, &api) && (api.Status == 401 || api.Status == 403):
			return fmt.Errorf("the API refused this key (%d %s): nothing was saved", api.Status, api.Code)
		case errors.As(err, &api):
			return fmt.Errorf("could not check the key (%d %s): nothing was saved, try again in a moment", api.Status, api.Code)
		default:
			return fmt.Errorf("could not reach the API to check the key, nothing was saved: %w", err)
		}
	}
	if e.store == nil {
		return errors.New("no place to keep the key on this system: use " + datasportsapi.EnvAPIKey + " instead")
	}
	if err := e.store.set(key); err != nil {
		return fmt.Errorf("saving the key in %s: %w", e.store.where(), err)
	}
	fmt.Fprintf(e.stdout, "Key checked and saved in %s.\n", e.store.where())
	if e.getenv(datasportsapi.EnvAPIKey) != "" {
		fmt.Fprintf(e.stdout, "Note: %s is set in this shell and wins over the saved key.\n", datasportsapi.EnvAPIKey)
	}
	return nil
}

func logout(e *env) error {
	if e.store == nil {
		return errors.New("no saved key on this system")
	}
	k, err := e.store.get()
	if err != nil {
		return err
	}
	if k == "" {
		fmt.Fprintln(e.stdout, "No key was saved.")
		return nil
	}
	if err := e.store.del(); err != nil {
		return fmt.Errorf("removing the key from %s: %w", e.store.where(), err)
	}
	fmt.Fprintf(e.stdout, "Key removed from %s.\n", e.store.where())
	return nil
}

// readSecretTTY asks for the key with the terminal's echo off (stty, on systems
// that have it); from a pipe it reads the first line. Ctrl-C at the prompt ends it
// with the echo turned back on.
func readSecretTTY(ctx context.Context, prompt string) (string, error) {
	fi, err := os.Stdin.Stat()
	interactive := err == nil && fi.Mode()&os.ModeCharDevice != 0
	restore := func() {}
	if interactive {
		fmt.Fprint(os.Stderr, prompt)
		quiet := false
		if runtime.GOOS != "windows" {
			if path, err := exec.LookPath("stty"); err == nil {
				off := exec.Command(path, "-echo")
				off.Stdin = os.Stdin
				if off.Run() == nil {
					quiet = true
					restore = func() {
						on := exec.Command(path, "echo")
						on.Stdin = os.Stdin
						_ = on.Run()
						fmt.Fprintln(os.Stderr)
					}
				}
			}
		}
		if !quiet {
			fmt.Fprint(os.Stderr, "(the key shows as you type) ")
		}
	}
	defer restore()
	type result struct {
		line string
		err  error
	}
	got := make(chan result, 1)
	go func() {
		line, err := bufio.NewReader(os.Stdin).ReadString('\n')
		if errors.Is(err, io.EOF) {
			err = nil
		}
		got <- result{line, err}
	}()
	select {
	case r := <-got:
		return r.line, r.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

/* ---------- the fallback: a file only the user can read ---------- */

type fileStore struct{ path, why string }

func newFileStore(why string) *fileStore {
	dir, err := os.UserConfigDir()
	if err != nil {
		home, _ := os.UserHomeDir()
		dir = home
	}
	return &fileStore{path: dir + string(os.PathSeparator) + "dsa" + string(os.PathSeparator) + "key", why: why}
}

func (f *fileStore) get() (string, error) {
	b, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func (f *fileStore) set(key string) error {
	dir := f.path[:strings.LastIndexByte(f.path, os.PathSeparator)]
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// A new file in the same folder, made private, then renamed over the old one: the
	// key is never in a file others can read, whatever mode an older file had.
	tmp, err := os.CreateTemp(dir, ".key-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.WriteString(key + "\n"); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), f.path)
}

func (f *fileStore) del() error {
	err := os.Remove(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (f *fileStore) where() string {
	if f.why != "" {
		return f.path + " (" + f.why + ")"
	}
	return f.path
}
