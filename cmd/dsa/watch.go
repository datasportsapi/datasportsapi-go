package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	datasportsapi "github.com/datasportsapi/datasportsapi-go"
)

func printWatchHelp(w io.Writer) {
	fmt.Fprintln(w, `dsa watch <channel> [<channel> …] [--state]

Follows WebSocket channels (Business and Enterprise) and prints each frame as one
line of JSON. With --state it prints the merged fixture state instead (the whole
fixture for fixture:<id>, the list for livescores and sport:<sport>) each time a
frame changes it. Ctrl-C ends it.

Channels: livescores, sport:<sport>, fixture:<id>, tracking:<id>, odds:<id>, …
  dsa watch livescores sport:tennis
  dsa watch fixture:201331 --state`)
}

// watch prints a stream's frames until Ctrl-C or a fatal error. The stream
// reconnects and resyncs on its own (the SDK's Stream). Error frames (a channel the
// plan does not open, …) go to stderr; the protocol's own welcome and pong are not
// printed.
func watch(ctx context.Context, e *env, g global, channels []string) error {
	if len(channels) == 0 {
		return usagef("watch needs at least one channel (livescores, sport:tennis, fixture:<id>, …)")
	}
	for _, ch := range channels {
		if strings.TrimSpace(ch) == "" || strings.ContainsAny(ch, " \t") {
			return usagef("%q is not a channel name", ch)
		}
	}
	c, err := client(e, g)
	if err != nil {
		return err
	}
	s, err := c.Stream(ctx, channels, nil)
	if err != nil {
		return err
	}
	defer s.Close()
	for f := range s.Frames() {
		switch f.Type {
		case "welcome", "pong":
			continue
		case "error":
			fmt.Fprintf(e.stderr, "dsa: %s\n", compact(f.Raw))
			continue
		}
		if !g.state || f.Channel == "" {
			if _, err := fmt.Fprintf(e.stdout, "%s\n", compact(f.Raw)); err != nil {
				return err
			}
			continue
		}
		state, err := s.FixturesJSON(f.Channel)
		if errors.Is(err, datasportsapi.ErrNoState) {
			// A channel that keeps no fixture state (odds, tracking, …): every frame as it comes.
			fmt.Fprintf(e.stdout, "%s\n", compact(f.Raw))
			continue
		}
		if err != nil || !changesState(f.Type) {
			continue
		}
		if _, err := fmt.Fprintf(e.stdout, "%s\n", state); err != nil {
			return err
		}
	}
	err = s.Err()
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, datasportsapi.ErrStreamClosed) {
		return nil // Ctrl-C is how a watch ends
	}
	return err
}

// changesState: the frames that change what a stream holds for a fixture channel.
func changesState(t string) bool {
	switch t {
	case "snapshot", "delta", "fixture", "removed":
		return true
	}
	return false
}

func compact(raw json.RawMessage) string {
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return strings.TrimSpace(string(raw))
	}
	return b.String()
}
