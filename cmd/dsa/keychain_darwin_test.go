package main

import (
	"os"
	"testing"
)

// Writes, reads and removes a test entry in the real login keychain. Opt-in:
// DSA_KEYCHAIN_TEST=1 go test ./cmd/dsa -run Keychain
func TestKeychainRoundTrip(t *testing.T) {
	if os.Getenv("DSA_KEYCHAIN_TEST") != "1" {
		t.Skip("set DSA_KEYCHAIN_TEST=1 to touch the real keychain")
	}
	keyService = "datasportsapi-cli-test"
	defer func() { keyService = "datasportsapi" }()
	s, ok := osKeyStore().(*macKeychain)
	if !ok {
		t.Skip("no security tool")
	}
	if err := s.set("test-key-not-real-0000"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.get(); err != nil || got != "test-key-not-real-0000" {
		t.Fatalf("get %q %v", got, err)
	}
	if err := s.set("test-key-not-real-1111"); err != nil { // -U updates in place
		t.Fatal(err)
	}
	if got, _ := s.get(); got != "test-key-not-real-1111" {
		t.Fatalf("update: %q", got)
	}
	if err := s.del(); err != nil {
		t.Fatal(err)
	}
	if got, err := s.get(); err != nil || got != "" {
		t.Fatalf("after delete %q %v", got, err)
	}
}
