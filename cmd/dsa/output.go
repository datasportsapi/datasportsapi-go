package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// printer writes answers in the chosen format. -o json prints each answer whole,
// its fields in the API's own order (with --all, one envelope whose data holds every
// page's rows and whose meta is the last page's); jsonl, table and csv print only the
// rows of data. --fields keeps the named fields, in the order given.
type printer struct {
	w       io.Writer
	g       global
	rawRows []json.RawMessage // jsonl / json --all: rows as the API sent them
	rows    []any             // table and csv: rows decoded
	meta    json.RawMessage
	single  bool // data was an object, not a list
	plain   bool // an answer with no data envelope, printed as it came
}

func newPrinter(w io.Writer, g global) *printer { return &printer{w: w, g: g} }

func (p *printer) page(raw json.RawMessage) error {
	if p.g.output == "json" && p.g.raw {
		_, err := p.w.Write(append(bytes.TrimRight(raw, "\n"), '\n'))
		return err
	}
	var env struct {
		Data json.RawMessage `json:"data"`
		Meta json.RawMessage `json:"meta"`
	}
	if err := json.Unmarshal(raw, &env); err != nil || env.Data == nil {
		// Not an envelope: print it as it came, in every format.
		p.plain = true
		return writeIndented(p.w, raw)
	}
	p.meta = env.Meta
	var rows []json.RawMessage
	if t := bytes.TrimSpace(env.Data); len(t) > 0 && t[0] == '[' {
		if err := json.Unmarshal(env.Data, &rows); err != nil {
			return err
		}
	} else {
		rows = []json.RawMessage{env.Data}
		p.single = true
	}
	if len(p.g.fields) > 0 {
		for i, r := range rows {
			v, err := decode(r)
			if err != nil {
				return err
			}
			b, err := marshal(pick(v, p.g.fields))
			if err != nil {
				return err
			}
			rows[i] = b
		}
	}
	switch p.g.output {
	case "jsonl":
		for _, r := range rows {
			if _, err := fmt.Fprintf(p.w, "%s\n", compactJSON(r)); err != nil {
				return err
			}
		}
		return nil
	case "json":
		if p.g.all {
			p.rawRows = append(p.rawRows, rows...)
			return nil
		}
		if len(p.g.fields) == 0 {
			return writeIndented(p.w, raw)
		}
		data := json.RawMessage("[" + string(bytes.Join(asBytes(rows), []byte(","))) + "]")
		if p.single {
			data = rows[0]
		}
		return writeEnvelope(p.w, data, env.Meta)
	}
	for _, r := range rows {
		v, err := decode(r)
		if err != nil {
			return err
		}
		p.rows = append(p.rows, v)
	}
	return nil
}

func (p *printer) finish() error {
	if p.plain {
		return nil
	}
	switch p.g.output {
	case "jsonl":
		return nil
	case "json":
		if !p.g.all {
			return nil
		}
		data := json.RawMessage("[" + string(bytes.Join(asBytes(p.rawRows), []byte(","))) + "]")
		return writeEnvelope(p.w, data, p.meta)
	case "csv":
		if len(p.rows) == 0 && len(p.g.fields) == 0 {
			return nil // no rows and no columns to name
		}
		return writeCSV(p.w, p.rows, p.columns())
	default:
		if p.single && len(p.g.fields) == 0 && len(p.rows) == 1 {
			return writeRecord(p.w, p.rows[0])
		}
		return writeTable(p.w, p.rows, p.columns())
	}
}

func asBytes(rows []json.RawMessage) [][]byte {
	out := make([][]byte, len(rows))
	for i, r := range rows {
		out[i] = bytes.TrimSpace(r)
	}
	return out
}

func writeEnvelope(w io.Writer, data, meta json.RawMessage) error {
	var b bytes.Buffer
	b.WriteString(`{"data":`)
	b.Write(data)
	if meta != nil {
		b.WriteString(`,"meta":`)
		b.Write(meta)
	}
	b.WriteString("}")
	return writeIndented(w, b.Bytes())
}

// writeIndented prints JSON indented, its keys in the order they came.
func writeIndented(w io.Writer, raw []byte) error {
	var b bytes.Buffer
	if err := json.Indent(&b, bytes.TrimSpace(raw), "", "  "); err != nil {
		_, err := w.Write(append(bytes.TrimRight(raw, "\n"), '\n'))
		return err
	}
	b.WriteByte('\n')
	_, err := w.Write(b.Bytes())
	return err
}

func compactJSON(raw []byte) []byte {
	var b bytes.Buffer
	if json.Compact(&b, raw) != nil {
		return bytes.TrimSpace(raw)
	}
	return b.Bytes()
}

// marshal writes JSON without escaping & < > (the API's text as it is).
func marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}

func decode(raw json.RawMessage) (any, error) {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	err := dec.Decode(&v)
	return v, err
}

// pick keeps the dotted paths of a row ("id", "home.name") as nested objects, in
// the order the paths were given; columns() reads the same paths flat.
func pick(row any, fields []string) *ordered {
	out := newOrdered()
	for _, f := range fields {
		v, ok := lookup(row, f)
		if !ok {
			continue
		}
		cur := out
		parts := strings.Split(f, ".")
		for i, part := range parts {
			if i == len(parts)-1 {
				cur.set(part, v)
				break
			}
			next, ok := cur.get(part).(*ordered)
			if !ok {
				next = newOrdered()
				cur.set(part, next)
			}
			cur = next
		}
	}
	return out
}

// ordered is a JSON object that keeps its keys in the order they were set.
type ordered struct {
	keys []string
	vals map[string]any
}

func newOrdered() *ordered { return &ordered{vals: map[string]any{}} }

func (o *ordered) get(k string) any { return o.vals[k] }

func (o *ordered) set(k string, v any) {
	if _, ok := o.vals[k]; !ok {
		o.keys = append(o.keys, k)
	}
	o.vals[k] = v
}

func (o *ordered) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range o.keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := marshal(k)
		b.Write(kb)
		b.WriteByte(':')
		vb, err := marshal(o.vals[k])
		if err != nil {
			return nil, err
		}
		b.Write(vb)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

func lookup(v any, path string) (any, bool) {
	cur := v
	for _, part := range strings.Split(path, ".") {
		switch c := cur.(type) {
		case map[string]any:
			x, ok := c[part]
			if !ok {
				return nil, false
			}
			cur = x
		case []any:
			i, err := strconv.Atoi(part)
			if err != nil || i < 0 || i >= len(c) {
				return nil, false
			}
			cur = c[i]
		default:
			return nil, false
		}
	}
	return cur, true
}

// columns: the --fields, else every scalar of the rows' top level (in the first
// row's key order, then new keys as they appear) and, for a nested object, its
// name (or id). Lists are left out of a table: --fields reaches into them (a.0.b).
func (p *printer) columns() []string {
	if len(p.g.fields) > 0 {
		return p.g.fields
	}
	var cols []string
	seen := map[string]bool{}
	add := func(c string) {
		if !seen[c] {
			seen[c] = true
			cols = append(cols, c)
		}
	}
	for i, r := range p.rows {
		if i >= 50 {
			break
		}
		m, ok := r.(map[string]any)
		if !ok {
			add("value")
			continue
		}
		for _, k := range orderedKeys(m) {
			switch v := m[k].(type) {
			case map[string]any:
				if _, ok := v["name"]; ok {
					add(k + ".name")
				} else if _, ok := v["id"]; ok {
					add(k + ".id")
				}
			case []any:
			default:
				add(k)
			}
		}
	}
	return cols
}

// orderedKeys: Go maps forget the order, so keys come sorted with the usual
// leading ones (id, name, …) first.
func orderedKeys(m map[string]any) []string {
	lead := []string{"id", "name", "slug", "type", "status", "startTime", "home", "away", "score"}
	var keys []string
	for _, l := range lead {
		if _, ok := m[l]; ok {
			keys = append(keys, l)
		}
	}
	var rest []string
	for k := range m {
		if !contains(lead, k) {
			rest = append(rest, k)
		}
	}
	sort.Strings(rest)
	return append(keys, rest...)
}

func cell(row any, col string) string {
	var v any
	if col == "value" {
		if _, isMap := row.(map[string]any); !isMap {
			v = row
		}
	} else {
		x, ok := lookup(row, col)
		if !ok {
			return ""
		}
		v = x
	}
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		return strconv.FormatBool(x)
	default:
		b, _ := json.Marshal(x)
		return string(b)
	}
}

func writeCSV(w io.Writer, rows []any, cols []string) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(cols); err != nil {
		return err
	}
	for _, r := range rows {
		rec := make([]string, len(cols))
		for i, c := range cols {
			rec[i] = cell(r, c)
		}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

const maxCell = 40

func clip(s string) string {
	s = strings.ReplaceAll(strings.ReplaceAll(s, "\n", " "), "\t", " ")
	if utf8.RuneCountInString(s) <= maxCell {
		return s
	}
	r := []rune(s)
	return string(r[:maxCell-1]) + "…"
}

func writeTable(w io.Writer, rows []any, cols []string) error {
	if len(rows) == 0 {
		_, err := fmt.Fprintln(w, "(no rows)")
		return err
	}
	width := make([]int, len(cols))
	grid := make([][]string, len(rows))
	for i, c := range cols {
		width[i] = utf8.RuneCountInString(c)
	}
	for j, r := range rows {
		grid[j] = make([]string, len(cols))
		for i, c := range cols {
			s := clip(cell(r, c))
			grid[j][i] = s
			if n := utf8.RuneCountInString(s); n > width[i] {
				width[i] = n
			}
		}
	}
	line := func(cells []string) string {
		var b strings.Builder
		for i, s := range cells {
			if i > 0 {
				b.WriteString("  ")
			}
			b.WriteString(s)
			if i < len(cells)-1 {
				b.WriteString(strings.Repeat(" ", width[i]-utf8.RuneCountInString(s)))
			}
		}
		return strings.TrimRight(b.String(), " ")
	}
	head := make([]string, len(cols))
	rule := make([]string, len(cols))
	for i, c := range cols {
		head[i] = strings.ToUpper(c)
		rule[i] = strings.Repeat("─", width[i])
	}
	fmt.Fprintln(w, line(head))
	fmt.Fprintln(w, line(rule))
	for _, g := range grid {
		if _, err := fmt.Fprintln(w, line(g)); err != nil {
			return err
		}
	}
	return nil
}

// writeRecord prints one object as two columns: field and value (nested objects
// one level down as a.b).
func writeRecord(w io.Writer, row any) error {
	m, ok := row.(map[string]any)
	if !ok {
		_, err := fmt.Fprintln(w, cell(row, "value"))
		return err
	}
	type kv struct{ k, v string }
	var out []kv
	for _, k := range orderedKeys(m) {
		if sub, ok := m[k].(map[string]any); ok {
			for _, k2 := range orderedKeys(sub) {
				if _, nested := sub[k2].(map[string]any); nested {
					continue
				}
				out = append(out, kv{k + "." + k2, clip(cell(sub, k2))})
			}
			continue
		}
		out = append(out, kv{k, clip(cell(m, k))})
	}
	wk := 0
	for _, x := range out {
		if n := utf8.RuneCountInString(x.k); n > wk {
			wk = n
		}
	}
	for _, x := range out {
		if _, err := fmt.Fprintf(w, "%-*s  %s\n", wk, x.k, x.v); err != nil {
			return err
		}
	}
	return nil
}
