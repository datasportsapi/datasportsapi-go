// Command dsa is the DataSportsAPI command line: every endpoint as a shell
// command, with JSON, JSON lines, table and CSV output, paging in one flag and a
// live watch of any WebSocket channel.
//
//	dsa login                                   verify a key once and keep it in the OS keychain
//	dsa livescores list --sport football -o table
//	dsa search query arsenal --fields id,type,name
//	dsa leagues standings 195828 --season 200386 -o csv
//	dsa teams fixtures 3758 --type recent --all -o jsonl
//	dsa watch livescores --state                (Business and up)
//
// The key comes from --api-key, else DATASPORTSAPI_API_KEY, else the one dsa
// login saved. Docs: https://datasportsapi.com/sdks/cli/
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"time"

	datasportsapi "github.com/datasportsapi/datasportsapi-go"
)

// command is one API operation as a shell command (commands_gen.go).
type command struct {
	Group, Action, Method, Path string
	Args                        []argSpec
	Body                        bool
	Paged                       string // "", "page" or "cursor"
	Summary, Plans, Docs        string
	Flags                       []flagSpec
}

// argSpec is a positional argument: a value of the path, or a required parameter
// the docs write positionally ("dsa fixtures list <date>").
type argSpec struct {
	Name, In, Type string
	Enum           []string
}

// flagSpec is a query parameter (or a body field) taken as --name value.
type flagSpec struct {
	Name, Type string
	Required   bool
	Enum       []string
	Desc       string
}

const docsURL = "https://datasportsapi.com/sdks/cli/"

// Exit codes: 0 done, 1 the API or the network refused, 2 the command line was
// wrong, 130 stopped with Ctrl-C (as shells report SIGINT).
const (
	exitOK          = 0
	exitAPI         = 1
	exitUsage       = 2
	exitInterrupted = 130
)

// env is what the program touches outside itself, so tests can stand in for it.
type env struct {
	stdin          io.Reader
	stdout, stderr io.Writer
	getenv         func(string) string
	store          keyStore
	newClient      func(opts ...datasportsapi.Option) *datasportsapi.Client
	readSecret     func(ctx context.Context, prompt string) (string, error)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	// After the first Ctrl-C, a second one ends the program at once.
	go func() { <-ctx.Done(); stop() }()
	e := &env{stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr, getenv: os.Getenv, store: osKeyStore(), newClient: datasportsapi.NewClient, readSecret: readSecretTTY}
	os.Exit(run(ctx, e, os.Args[1:]))
}

// global holds the flags every command takes.
type global struct {
	apiKey   string
	output   string
	fields   []string
	raw      bool
	all      bool
	maxPages int
	state    bool
	timeout  time.Duration
	help     bool
}

// usageError is a mistake on the command line: printed with a hint, exit 2.
type usageError struct{ msg string }

func (u usageError) Error() string { return u.msg }

func usagef(format string, a ...any) error { return usageError{fmt.Sprintf(format, a...)} }

func run(ctx context.Context, e *env, argv []string) int {
	err := dispatch(ctx, e, argv)
	if err == nil {
		return exitOK
	}
	var u usageError
	if errors.As(err, &u) {
		fmt.Fprintf(e.stderr, "dsa: %s\nRun dsa help, or see %s\n", u.msg, docsURL)
		return exitUsage
	}
	var api *datasportsapi.APIError
	if errors.As(err, &api) {
		msg := api.Message
		if msg == "" {
			msg = "the API refused the call"
		}
		fmt.Fprintf(e.stderr, "dsa: %d %s: %s\n", api.Status, api.Code, msg)
		if api.UpgradeURL != "" {
			fmt.Fprintf(e.stderr, "     see %s\n", api.UpgradeURL)
		}
		return exitAPI
	}
	if errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return exitInterrupted
	}
	fmt.Fprintf(e.stderr, "dsa: %s\n", strings.TrimPrefix(err.Error(), "datasportsapi: "))
	return exitAPI
}

func dispatch(ctx context.Context, e *env, argv []string) error {
	g, words, rest, err := parseLine(argv)
	if err != nil {
		return err
	}
	if len(words) == 0 {
		if g.help || len(rest) == 0 {
			printOverview(e.stdout)
			return nil
		}
		return usagef("unknown flag %s", rest[0].name)
	}
	switch words[0] {
	case "help":
		return help(e.stdout, words[1:])
	case "version":
		fmt.Fprintf(e.stdout, "dsa %s (datasportsapi-go)\n", datasportsapi.Version)
		return nil
	case "login":
		if g.help {
			fmt.Fprintln(e.stdout, "dsa login [--api-key KEY]\n\nChecks the key with one request and keeps it in the OS keychain. Without --api-key it asks for the key (or reads it from a pipe).")
			return nil
		}
		if len(words) > 1 {
			return usagef("dsa login takes the key with --api-key, from a pipe or at the prompt, not as an argument")
		}
		return login(ctx, e, g)
	case "logout":
		if g.help {
			fmt.Fprintln(e.stdout, "dsa logout\n\nRemoves the saved key from the OS keychain.")
			return nil
		}
		return logout(e)
	case "watch":
		if g.help {
			printWatchHelp(e.stdout)
			return nil
		}
		if len(rest) > 0 {
			return usagef("watch takes no flag --%s", rest[0].name)
		}
		if g.output != "json" || len(g.fields) > 0 || g.all || g.raw {
			return usagef("watch prints JSON lines: -o, --fields, --all and --raw do not apply")
		}
		return watch(ctx, e, g, words[1:])
	}
	if len(words) == 1 {
		if !hasGroup(words[0]) {
			return usagef("unknown command %q", words[0])
		}
		printGroup(e.stdout, words[0])
		return nil
	}
	cmd := find(words[0], words[1])
	if cmd == nil {
		if !hasGroup(words[0]) {
			return usagef("unknown command %q", words[0])
		}
		return usagef("%s has no action %q (dsa %s lists them)", words[0], words[1], words[0])
	}
	if g.help {
		printCommand(e.stdout, cmd)
		return nil
	}
	if g.state {
		return usagef("--state belongs to dsa watch")
	}
	if g.raw && (g.output != "json" || len(g.fields) > 0) {
		return usagef("--raw prints the answer untouched: it goes with -o json and no --fields")
	}
	return call(ctx, e, g, cmd, words[2:], rest)
}

// flagValue is a --name value pair the global parser did not take.
type flagValue struct{ name, value string }

// parseLine splits argv into the global flags, the words (command, action,
// positional values) and the command's own flags. A flag is --name value,
// --name=value or, for the switches, --name alone.
func parseLine(argv []string) (g global, words []string, rest []flagValue, err error) {
	g.output = "json"
	switches := map[string]*bool{"raw": &g.raw, "all": &g.all, "state": &g.state, "help": &g.help, "h": &g.help}
	for i := 0; i < len(argv); i++ {
		a := argv[i]
		if a == "--" {
			words = append(words, argv[i+1:]...)
			break
		}
		if a == "--version" || a == "-v" {
			words = append(words, "version")
			continue
		}
		if !strings.HasPrefix(a, "-") || a == "-" || isNumber(a) {
			words = append(words, a)
			continue
		}
		name := strings.TrimLeft(a, "-")
		value, hasValue := "", false
		if k := strings.IndexByte(name, '='); k >= 0 {
			name, value, hasValue = name[:k], name[k+1:], true
		}
		if p, ok := switches[name]; ok {
			if hasValue {
				b, perr := strconv.ParseBool(value)
				if perr != nil {
					return g, nil, nil, usagef("--%s takes no value", name)
				}
				*p = b
			} else {
				*p = true
			}
			continue
		}
		if !hasValue {
			if i+1 >= len(argv) {
				return g, nil, nil, usagef("--%s needs a value", name)
			}
			i++
			value = argv[i]
		}
		switch name {
		case "api-key":
			if strings.TrimSpace(value) == "" {
				return g, nil, nil, usagef("--api-key is empty")
			}
			g.apiKey = value
		case "o", "output":
			switch value {
			case "json", "jsonl", "table", "csv":
				g.output = value
			default:
				return g, nil, nil, usagef("-o takes json, jsonl, table or csv, not %q", value)
			}
		case "fields":
			for _, f := range strings.Split(value, ",") {
				if f = strings.TrimSpace(f); f != "" {
					g.fields = append(g.fields, f)
				}
			}
		case "max-pages":
			n, perr := strconv.Atoi(value)
			if perr != nil || n < 1 {
				return g, nil, nil, usagef("--max-pages takes a whole number from 1 up")
			}
			g.maxPages = n
		case "timeout":
			d, perr := time.ParseDuration(value)
			if perr != nil || d <= 0 {
				return g, nil, nil, usagef("--timeout takes a duration such as 30s or 2m")
			}
			g.timeout = d
		default:
			rest = append(rest, flagValue{name, value})
		}
	}
	return g, words, rest, nil
}

// isNumber lets a negative number stand as a value (a tz offset such as -5).
func isNumber(s string) bool {
	_, err := strconv.ParseFloat(s, 64)
	return err == nil
}

func find(group, action string) *command {
	for i := range commands {
		if commands[i].Group == group && commands[i].Action == action {
			return &commands[i]
		}
	}
	return nil
}

func hasGroup(group string) bool {
	for i := range commands {
		if commands[i].Group == group {
			return true
		}
	}
	return false
}

// client makes the API client with the key from --api-key, the environment or the keychain.
func client(e *env, g global) (*datasportsapi.Client, error) {
	key := strings.TrimSpace(g.apiKey)
	if key == "" {
		key = strings.TrimSpace(e.getenv(datasportsapi.EnvAPIKey))
	}
	if key == "" && e.store != nil {
		k, err := e.store.get()
		if err != nil {
			return nil, err
		}
		key = k
	}
	if key == "" {
		return nil, usagef("no API key: run dsa login, set %s or pass --api-key", datasportsapi.EnvAPIKey)
	}
	opts := []datasportsapi.Option{datasportsapi.WithAPIKey(key)}
	if g.timeout > 0 {
		opts = append(opts, datasportsapi.WithTimeout(g.timeout))
	}
	return e.newClient(opts...), nil
}

// call runs one endpoint command and prints its answer (every page of it with --all).
func call(ctx context.Context, e *env, g global, cmd *command, positional []string, flags []flagValue) error {
	if len(positional) > len(cmd.Args) {
		return usagef("%s takes %s", commandLine(cmd), argList(cmd, len(positional)))
	}
	if g.maxPages > 0 && !g.all {
		return usagef("--max-pages goes with --all")
	}
	if g.all && cmd.Paged == "" {
		return usagef("%s returns one page: --all does not apply", commandLine(cmd))
	}
	// The arguments: positional, in the docs' order; one not given positionally may
	// come as a flag of its name (dsa fixtures list --date 2026-12-17).
	values := map[string]string{}
	for i, v := range positional {
		values[cmd.Args[i].Name] = v
	}
	var rest []flagValue
	for _, f := range flags {
		if a := argByName(cmd, f.name); a != nil {
			if _, dup := values[a.Name]; dup {
				return usagef("<%s> is given twice", a.Name)
			}
			values[a.Name] = f.value
			continue
		}
		rest = append(rest, f)
	}
	path := cmd.Path
	query := url.Values{}
	body := map[string]any{}
	// put places one value; label names it in a message (<id>, --season).
	put := func(name, label, in, typ, value string) error {
		if typ == "integer" {
			if _, err := strconv.ParseInt(value, 10, 64); err != nil {
				return usagef("%s takes a whole number, not %q", label, value)
			}
		}
		switch in {
		case "path":
			path = strings.Replace(path, "{"+name+"}", url.PathEscape(value), 1)
		case "body":
			if typ == "integer" {
				n, _ := strconv.ParseInt(value, 10, 64)
				body[name] = n
			} else {
				body[name] = value
			}
		default:
			query.Set(name, value) // a flag given twice: the last one counts
		}
		return nil
	}
	for _, a := range cmd.Args {
		v, ok := values[a.Name]
		if !ok {
			return usagef("%s needs %s", commandLine(cmd), argList(cmd, len(positional)))
		}
		if err := put(a.Name, "<"+a.Name+">", a.In, a.Type, v); err != nil {
			return err
		}
	}
	given := map[string]bool{}
	for _, f := range rest {
		spec := flagByName(cmd, f.name)
		if spec == nil {
			return usagef("%s takes no flag --%s (dsa %s %s --help lists them)", commandLine(cmd), f.name, cmd.Group, cmd.Action)
		}
		in := "query"
		if cmd.Body {
			in = "body"
		}
		if err := put(f.name, "--"+f.name, in, spec.Type, f.value); err != nil {
			return err
		}
		given[f.name] = true
	}
	for _, f := range cmd.Flags {
		if f.Required && !given[f.Name] {
			return usagef("%s needs --%s", commandLine(cmd), f.Name)
		}
	}
	c, err := client(e, g)
	if err != nil {
		return err
	}
	var payload any
	if cmd.Body {
		payload = body
	}
	out := newPrinter(e.stdout, g)
	pages := 0
	seen := map[string]bool{}
	for {
		var raw json.RawMessage
		if err := c.Request(ctx, cmd.Method, path, query, payload, &raw); err != nil {
			return err
		}
		pages++
		if err := out.page(raw); err != nil {
			return err
		}
		if !g.all || (g.maxPages > 0 && pages >= g.maxPages) {
			break
		}
		next, ok := nextPage(raw, cmd.Paged == "cursor", query)
		if !ok {
			break
		}
		// A cursor or page the walk has already asked for would never end.
		if k := next.Encode(); seen[k] {
			break
		} else {
			seen[k] = true
		}
		query = next
	}
	return out.finish()
}

func argByName(cmd *command, name string) *argSpec {
	for i := range cmd.Args {
		if cmd.Args[i].Name == name {
			return &cmd.Args[i]
		}
	}
	return nil
}

// nextPage reads meta from an answer and returns the query of the following page,
// by the SDK's rule: a non-empty nextCursor wins where the operation takes one, else
// hasNextPage moves to page + 1, else the walk ends.
func nextPage(raw json.RawMessage, takesCursor bool, query url.Values) (url.Values, bool) {
	var env struct {
		Meta struct {
			HasNextPage *bool   `json:"hasNextPage"`
			Page        *int64  `json:"page"`
			NextCursor  *string `json:"nextCursor"`
		} `json:"meta"`
	}
	if json.Unmarshal(raw, &env) != nil {
		return nil, false
	}
	m := env.Meta
	q := url.Values{}
	for k, v := range query {
		q[k] = append([]string(nil), v...)
	}
	if takesCursor && m.NextCursor != nil && *m.NextCursor != "" {
		q.Del("page")
		q.Set("cursor", *m.NextCursor)
		return q, true
	}
	if m.HasNextPage == nil || !*m.HasNextPage {
		return nil, false
	}
	var cur int64
	if m.Page != nil {
		cur = *m.Page
	} else if p, err := strconv.ParseInt(query.Get("page"), 10, 64); err == nil {
		cur = p
	}
	q.Del("cursor")
	q.Set("page", strconv.FormatInt(cur+1, 10))
	return q, true
}

func flagByName(cmd *command, name string) *flagSpec {
	for i := range cmd.Flags {
		if cmd.Flags[i].Name == name {
			return &cmd.Flags[i]
		}
	}
	return nil
}

func isArg(cmd *command, name string) bool {
	for _, a := range cmd.Args {
		if a.Name == name {
			return true
		}
	}
	return false
}

func contains(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}

func commandLine(cmd *command) string { return "dsa " + cmd.Group + " " + cmd.Action }

func argList(cmd *command, got int) string {
	names := make([]string, len(cmd.Args))
	for i, a := range cmd.Args {
		names[i] = "<" + a.Name + ">"
	}
	if len(names) == 0 {
		return fmt.Sprintf("no arguments (got %d)", got)
	}
	return fmt.Sprintf("%s (got %d)", strings.Join(names, " "), got)
}

/* ---------- help ---------- */

func groups() []string {
	seen := map[string]bool{}
	var out []string
	for _, c := range commands {
		if !seen[c.Group] {
			seen[c.Group] = true
			out = append(out, c.Group)
		}
	}
	sort.Strings(out)
	return out
}

func printOverview(w io.Writer) {
	fmt.Fprintf(w, `dsa %s: the DataSportsAPI command line

Usage:
  dsa <group> <action> [arguments] [--flag value …] [-o json|jsonl|table|csv]
  dsa login | logout | watch <channel…> [--state] | version | help [group [action]]

Every endpoint is a command: the path's values are arguments, the query
parameters are flags of the same name.

Output:
  -o json      the whole answer, as the API sends it (the default)
  -o jsonl     one row of data per line
  -o table     the rows as a table
  -o csv       the rows as CSV
  --fields a,b.c   only these fields of each row
  --raw            the answer's bytes untouched (-o json)
  --all            follow every page of a list (--max-pages N stops after N)

Key: --api-key, else %s, else the key dsa login saved.

Groups:
`, datasportsapi.Version, datasportsapi.EnvAPIKey)
	gs := groups()
	line := "  "
	for i, g := range gs {
		if len(line)+len(g)+2 > 78 {
			fmt.Fprintln(w, strings.TrimRight(line, " "))
			line = "  "
		}
		line += g
		if i < len(gs)-1 {
			line += ", "
		}
	}
	fmt.Fprintln(w, line)
	fmt.Fprintf(w, "\ndsa <group> lists its actions; dsa <group> <action> --help explains one.\nDocs: %s\n", docsURL)
}

func help(w io.Writer, words []string) error {
	switch len(words) {
	case 0:
		printOverview(w)
	case 1:
		switch words[0] {
		case "watch":
			printWatchHelp(w)
		case "login", "logout":
			fmt.Fprintln(w, "dsa login [--api-key KEY]   check a key with one request and keep it in the OS keychain\ndsa logout                  remove it")
		default:
			if !hasGroup(words[0]) {
				return usagef("unknown command %q", words[0])
			}
			printGroup(w, words[0])
		}
	default:
		cmd := find(words[0], words[1])
		if cmd == nil {
			return usagef("unknown command %q", strings.Join(words[:2], " "))
		}
		printCommand(w, cmd)
	}
	return nil
}

func printGroup(w io.Writer, group string) {
	fmt.Fprintf(w, "dsa %s <action>\n\n", group)
	width := 0
	for _, c := range commands {
		if c.Group == group && len(c.Action) > width {
			width = len(c.Action)
		}
	}
	for _, c := range commands {
		if c.Group == group {
			fmt.Fprintf(w, "  %-*s  %s\n", width, c.Action, c.Summary)
		}
	}
}

func printCommand(w io.Writer, cmd *command) {
	line := commandLine(cmd)
	for _, a := range cmd.Args {
		line += " <" + a.Name + ">"
	}
	for _, f := range cmd.Flags {
		if f.Required {
			line += " --" + f.Name + " <" + f.Name + ">"
		}
	}
	if cmd.Paged != "" {
		line += " [--all]"
	}
	fmt.Fprintf(w, "%s\n\n%s\n\n%s %s\n", line, cmd.Summary, cmd.Method, cmd.Path)
	if cmd.Plans != "" {
		fmt.Fprintf(w, "Plans: %s\n", cmd.Plans)
	}
	if len(cmd.Flags) > 0 {
		fmt.Fprintln(w, "\nFlags:")
		for _, f := range cmd.Flags {
			if isArg(cmd, f.Name) {
				continue
			}
			req := ""
			if f.Required {
				req = " (required)"
			}
			fmt.Fprintf(w, "  --%s %s%s\n", f.Name, f.Type, req)
			if f.Desc != "" {
				fmt.Fprintf(w, "      %s\n", f.Desc)
			}
			if len(f.Enum) > 0 && len(f.Enum) <= 12 {
				fmt.Fprintf(w, "      one of: %s\n", strings.Join(f.Enum, ", "))
			}
		}
	}
	if cmd.Docs != "" {
		fmt.Fprintf(w, "\nDocs: %s\n", cmd.Docs)
	}
}
