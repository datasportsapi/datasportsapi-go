//go:build !darwin && !linux && !windows

package main

// Other systems (the BSDs, …): a file only the user can read.
func osKeyStore() keyStore { return newFileStore("") }
