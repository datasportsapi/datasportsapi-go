package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	datasportsapi "github.com/datasportsapi/datasportsapi-go"
)

const testKey = "test-key-not-real-0000"

type memStore struct{ key string }

func (m *memStore) get() (string, error) { return m.key, nil }
func (m *memStore) set(k string) error   { m.key = k; return nil }
func (m *memStore) del() error           { m.key = ""; return nil }
func (m *memStore) where() string        { return "memory" }

// harness runs dsa against a fake API and returns exit code, stdout, stderr and
// the requests the API saw.
func harness(t *testing.T, handler http.HandlerFunc, store *memStore, vars map[string]string, args ...string) (int, string, string, []*http.Request) {
	t.Helper()
	var seen []*http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r)
		handler(w, r)
	}))
	defer srv.Close()
	var out, errb bytes.Buffer
	if store == nil {
		store = &memStore{}
	}
	e := &env{
		stdin: strings.NewReader(""), stdout: &out, stderr: &errb,
		getenv: func(k string) string { return vars[k] },
		store:  store,
		newClient: func(opts ...datasportsapi.Option) *datasportsapi.Client {
			return datasportsapi.NewClient(append(opts, datasportsapi.WithBaseURL(srv.URL), datasportsapi.WithMaxRetries(0))...)
		},
		readSecret: func(context.Context, string) (string, error) { return testKey + "\n", nil },
	}
	code := run(context.Background(), e, args)
	return code, out.String(), errb.String(), seen
}

func jsonAnswer(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func TestEveryOperationHasACommand(t *testing.T) {
	if len(commands) < 150 {
		t.Fatalf("only %d commands", len(commands))
	}
	seen := map[string]bool{}
	for _, c := range commands {
		k := c.Group + " " + c.Action
		if seen[k] {
			t.Errorf("duplicate command %s", k)
		}
		seen[k] = true
		for _, a := range c.Args {
			if a.In == "path" && !strings.Contains(c.Path, "{"+a.Name+"}") {
				t.Errorf("%s: argument %s is not in %s", k, a.Name, c.Path)
			}
		}
	}
	for _, want := range []string{"livescores list", "fixtures lineups", "leagues standings", "search query", "teams fixtures"} {
		if !seen[want] {
			t.Errorf("the docs' command %q is missing", want)
		}
	}
}

func TestPathQueryAndKey(t *testing.T) {
	code, out, errOut, seen := harness(t, func(w http.ResponseWriter, r *http.Request) {
		jsonAnswer(w, map[string]any{"data": []any{map[string]any{"id": 1, "name": "Premier League"}}, "meta": map[string]any{}})
	}, nil, map[string]string{datasportsapi.EnvAPIKey: testKey}, "leagues", "standings", "195828", "--season", "200386")
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if len(seen) != 1 || seen[0].URL.Path != "/v2/leagues/195828/standings" || seen[0].URL.Query().Get("season") != "200386" {
		t.Fatalf("request %v", seen[0].URL)
	}
	if got := seen[0].Header.Get("Authorization"); got != "Bearer "+testKey {
		t.Fatalf("authorization %q", got)
	}
	if !strings.Contains(out, `"Premier League"`) {
		t.Fatalf("output %s", out)
	}
}

func TestRequiredQueryAsArgument(t *testing.T) {
	code, _, errOut, seen := harness(t, func(w http.ResponseWriter, r *http.Request) {
		jsonAnswer(w, map[string]any{"data": []any{}})
	}, nil, map[string]string{datasportsapi.EnvAPIKey: testKey}, "search", "query", "messi")
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if seen[0].URL.Path != "/v2/search" || seen[0].URL.Query().Get("q") != "messi" {
		t.Fatalf("request %v", seen[0].URL)
	}
}

func TestTableCSVJSONLAndFields(t *testing.T) {
	rows := []any{
		map[string]any{"id": 7, "name": "Arsenal", "country": map[string]any{"name": "England"}, "tags": []any{"a"}},
		map[string]any{"id": 8, "name": "Chelsea", "country": map[string]any{"name": "England"}},
	}
	h := func(w http.ResponseWriter, r *http.Request) { jsonAnswer(w, map[string]any{"data": rows}) }
	envs := map[string]string{datasportsapi.EnvAPIKey: testKey}

	_, out, _, _ := harness(t, h, nil, envs, "search", "query", "x", "-o", "table")
	if !strings.Contains(out, "ID") || !strings.Contains(out, "COUNTRY.NAME") || !strings.Contains(out, "Chelsea") || strings.Contains(out, "TAGS") {
		t.Fatalf("table:\n%s", out)
	}
	_, out, _, _ = harness(t, h, nil, envs, "search", "query", "x", "-o", "csv", "--fields", "id,country.name")
	if out != "id,country.name\n7,England\n8,England\n" {
		t.Fatalf("csv:\n%q", out)
	}
	_, out, _, _ = harness(t, h, nil, envs, "search", "query", "x", "-o", "jsonl", "--fields", "name")
	if out != "{\"name\":\"Arsenal\"}\n{\"name\":\"Chelsea\"}\n" {
		t.Fatalf("jsonl:\n%q", out)
	}
}

func TestAllFollowsPages(t *testing.T) {
	code, out, errOut, seen := harness(t, func(w http.ResponseWriter, r *http.Request) {
		page := r.URL.Query().Get("page")
		if page == "" || page == "0" {
			jsonAnswer(w, map[string]any{"data": []any{map[string]any{"id": 1}}, "meta": map[string]any{"page": 0, "hasNextPage": true}})
			return
		}
		jsonAnswer(w, map[string]any{"data": []any{map[string]any{"id": 2}}, "meta": map[string]any{"page": 1, "hasNextPage": false}})
	}, nil, map[string]string{datasportsapi.EnvAPIKey: testKey}, "teams", "fixtures", "42", "--type", "recent", "--all", "-o", "jsonl")
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	if len(seen) != 2 || seen[1].URL.Query().Get("page") != "1" || seen[1].URL.Query().Get("type") != "recent" {
		t.Fatalf("requests %d, second %v", len(seen), seen[len(seen)-1].URL)
	}
	if out != "{\"id\":1}\n{\"id\":2}\n" {
		t.Fatalf("out %q", out)
	}
}

func TestCursorPaging(t *testing.T) {
	_, _, _, seen := harness(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cursor") == "" {
			jsonAnswer(w, map[string]any{"data": []any{}, "meta": map[string]any{"hasNextPage": true, "nextCursor": "abc"}})
			return
		}
		jsonAnswer(w, map[string]any{"data": []any{}, "meta": map[string]any{"hasNextPage": false}})
	}, nil, map[string]string{datasportsapi.EnvAPIKey: testKey}, "fixtures", "list", "2026-12-17", "--all", "-o", "jsonl")
	if len(seen) != 2 || seen[1].URL.Query().Get("cursor") != "abc" || seen[1].URL.Query().Get("date") != "2026-12-17" {
		t.Fatalf("requests %d, second %v", len(seen), seen[len(seen)-1].URL)
	}
}

func TestUsageErrors(t *testing.T) {
	envs := map[string]string{datasportsapi.EnvAPIKey: testKey}
	never := func(w http.ResponseWriter, r *http.Request) { t.Errorf("no request expected, got %s", r.URL) }
	for _, args := range [][]string{
		{"nosuch"},
		{"fixtures", "nosuch"},
		{"fixtures", "lineups"}, // missing <id>
		{"leagues", "standings", "1", "--bogus", "x"}, // unknown flag
		{"fixtures", "lineups", "1", "--all"},         // not a list
		{"livescores", "list", "-o", "xml"},           // bad format
		{"categories", "calendar", "--category", "3"}, // missing --month
		{"fixtures", "get", "abc"},
		{"teams", "fixtures", "42", "--max-pages", "2"},
		{"fixtures", "get", "1", "--state"},
		{"livescores", "list", "--raw", "-o", "csv"},
		{"watch", "livescores", "-o", "table"},
		{"login", "sk_live_x"},
		{"fixtures", "get", "1", "--api-key="},
		{"leagues", "standings", "1", "--season", "abc"}, // not a number
	} {
		code, _, errOut, _ := harness(t, never, nil, envs, args...)
		if code != exitUsage {
			t.Errorf("%v: exit %d (%s)", args, code, errOut)
		}
	}
}

func TestNoKey(t *testing.T) {
	code, _, errOut, _ := harness(t, func(w http.ResponseWriter, r *http.Request) {}, &memStore{}, nil, "livescores", "list")
	if code != exitUsage || !strings.Contains(errOut, "dsa login") {
		t.Fatalf("exit %d: %s", code, errOut)
	}
}

func TestAPIErrorExit(t *testing.T) {
	code, _, errOut, _ := harness(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(403)
		_, _ = w.Write([]byte(`{"error":{"code":"endpoint_not_in_plan","message":"Not on your plan.","upgradeUrl":"https://datasportsapi.com/pricing/"}}`))
	}, nil, map[string]string{datasportsapi.EnvAPIKey: testKey}, "odds", "list", "football")
	if code != exitAPI || !strings.Contains(errOut, "endpoint_not_in_plan") || !strings.Contains(errOut, "pricing") {
		t.Fatalf("exit %d: %s", code, errOut)
	}
}

func TestLoginSavesAndKeyOrder(t *testing.T) {
	store := &memStore{}
	ok := func(w http.ResponseWriter, r *http.Request) { jsonAnswer(w, map[string]any{"data": []any{}}) }
	code, out, errOut, seen := harness(t, ok, store, nil, "login")
	if code != exitOK || store.key != testKey || !strings.Contains(out, "saved") {
		t.Fatalf("exit %d, key %q, %s %s", code, store.key, out, errOut)
	}
	if seen[0].URL.Path != "/v2/sports" {
		t.Fatalf("login checked %s", seen[0].URL.Path)
	}
	// The saved key is used; the environment wins over it; --api-key wins over both.
	_, _, _, seen = harness(t, ok, store, nil, "sports", "list")
	if seen[0].Header.Get("Authorization") != "Bearer "+testKey {
		t.Fatal("saved key not used")
	}
	envKey := "env-key-not-real-000000"
	_, _, _, seen = harness(t, ok, store, map[string]string{datasportsapi.EnvAPIKey: envKey}, "sports", "list")
	if seen[0].Header.Get("Authorization") != "Bearer "+envKey {
		t.Fatal("environment key did not win")
	}
	flagKey := "flag-key-not-real-00000"
	_, _, _, seen = harness(t, ok, store, map[string]string{datasportsapi.EnvAPIKey: envKey}, "sports", "list", "--api-key", flagKey)
	if seen[0].Header.Get("Authorization") != "Bearer "+flagKey {
		t.Fatal("--api-key did not win")
	}
	code, _, _, _ = harness(t, ok, store, nil, "logout")
	if code != exitOK || store.key != "" {
		t.Fatal("logout kept the key")
	}
}

func TestLoginRefusedKeyIsNotSaved(t *testing.T) {
	store := &memStore{}
	code, _, _, _ := harness(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(401)
		_, _ = w.Write([]byte(`{"error":{"code":"unauthorized","message":"Unknown key."}}`))
	}, store, nil, "login")
	if code == exitOK || store.key != "" {
		t.Fatalf("exit %d, saved %q", code, store.key)
	}
}

func TestHelp(t *testing.T) {
	for _, args := range [][]string{{}, {"help"}, {"fixtures"}, {"fixtures", "list", "--help"}, {"help", "watch"}, {"version"}} {
		code, out, errOut, _ := harness(t, func(w http.ResponseWriter, r *http.Request) { t.Errorf("help made a request") }, nil, nil, args...)
		if code != exitOK || out == "" {
			t.Errorf("%v: exit %d, %q %q", args, code, out, errOut)
		}
	}
}

func TestJSONKeepsTheAPIsOrderAndFieldsOrder(t *testing.T) {
	body := `{"data":[{"zeta":1,"id":7,"alpha":{"name":"x"}}],"meta":{"page":0}}`
	h := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
	envs := map[string]string{datasportsapi.EnvAPIKey: testKey}
	_, out, _, _ := harness(t, h, nil, envs, "search", "query", "x")
	if strings.Index(out, `"zeta"`) > strings.Index(out, `"id"`) || strings.Index(out, `"id"`) > strings.Index(out, `"alpha"`) {
		t.Fatalf("order lost:\n%s", out)
	}
	_, out, _, _ = harness(t, h, nil, envs, "search", "query", "x", "-o", "jsonl", "--fields", "zeta,alpha.name,id")
	if out != "{\"zeta\":1,\"alpha\":{\"name\":\"x\"},\"id\":7}\n" {
		t.Fatalf("fields order: %q", out)
	}
	_, out, _, _ = harness(t, h, nil, envs, "search", "query", "x", "-o", "jsonl")
	if out != "{\"zeta\":1,\"id\":7,\"alpha\":{\"name\":\"x\"}}\n" {
		t.Fatalf("jsonl: %q", out)
	}
}

func TestArgumentAsFlagAndNoLocalEnum(t *testing.T) {
	envs := map[string]string{datasportsapi.EnvAPIKey: testKey}
	ok := func(w http.ResponseWriter, r *http.Request) { jsonAnswer(w, map[string]any{"data": []any{}}) }
	code, _, errOut, seen := harness(t, ok, nil, envs, "fixtures", "list", "--date", "2026-12-17", "--sport", "a-sport-added-later")
	if code != exitOK {
		t.Fatalf("exit %d: %s", code, errOut)
	}
	q := seen[0].URL.Query()
	if q.Get("date") != "2026-12-17" || q.Get("sport") != "a-sport-added-later" {
		t.Fatalf("query %v", q)
	}
}

func TestVersionFlag(t *testing.T) {
	code, out, _, _ := harness(t, func(w http.ResponseWriter, r *http.Request) {}, nil, nil, "--version")
	if code != exitOK || !strings.HasPrefix(out, "dsa ") {
		t.Fatalf("exit %d %q", code, out)
	}
}

func TestLoginDoesNotSaveAnUncheckedKey(t *testing.T) {
	store := &memStore{}
	code, _, _, _ := harness(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		_, _ = w.Write([]byte(`{"error":{"code":"internal_error","message":"x"}}`))
	}, store, nil, "login")
	if code == exitOK || store.key != "" {
		t.Fatalf("exit %d, saved %q", code, store.key)
	}
}

func TestEmptyCSV(t *testing.T) {
	_, out, _, _ := harness(t, func(w http.ResponseWriter, r *http.Request) { jsonAnswer(w, map[string]any{"data": []any{}}) },
		nil, map[string]string{datasportsapi.EnvAPIKey: testKey}, "search", "query", "x", "-o", "csv")
	if out != "" {
		t.Fatalf("csv of nothing: %q", out)
	}
}

func TestInterruptedExit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out, errb bytes.Buffer
	e := &env{stdin: strings.NewReader(""), stdout: &out, stderr: &errb, getenv: func(string) string { return testKey }, store: &memStore{},
		newClient: func(opts ...datasportsapi.Option) *datasportsapi.Client {
			return datasportsapi.NewClient(append(opts, datasportsapi.WithBaseURL("http://127.0.0.1:1"))...)
		},
		readSecret: func(context.Context, string) (string, error) { return "", nil }}
	if code := run(ctx, e, []string{"sports", "list"}); code != exitInterrupted {
		t.Fatalf("exit %d (%s)", code, errb.String())
	}
}
