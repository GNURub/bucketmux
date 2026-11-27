package main

// Shared building blocks of the resource commands.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// listQuery builds the query of a listing from the flags that were given, so the
// server keeps its own defaults. params maps flag names to query parameters.
func listQuery(flags *flag.FlagSet, params map[string]string) url.Values {
	query := url.Values{}
	flags.Visit(func(f *flag.Flag) {
		if param, ok := params[f.Name]; ok {
			query.Set(param, f.Value.String())
		}
	})
	return query
}

// tableSpec describes the --table form of a listing. Columns are "HEADER=field"
// where field may be a dotted path.
type tableSpec struct {
	rows    string // field holding the rows when the response is an object
	columns []string
	next    [][2]string // {response field, flag that resumes the listing}
}

// listFlags runs a list command: it adds --table to flags, parses args and
// prints the response of path.
func (c *adminCLI) listFlags(ctx context.Context, flags *flag.FlagSet, args []string, path string, params map[string]string, required []string, spec tableSpec) error {
	table := flags.Bool("table", false, "")
	if err := parseAdminFlags(flags, args); err != nil {
		return err
	}
	if err := requireFlags(flags, required...); err != nil {
		return err
	}
	body, err := c.call(ctx, adminRequest{method: http.MethodGet, path: path, query: listQuery(flags, params)})
	if err != nil {
		return err
	}
	if !*table {
		return c.printBody(body)
	}
	return c.printRows(body, spec)
}

// simpleList is a list command whose only flag is --table.
func (c *adminCLI) simpleList(ctx context.Context, command string, args []string, path string, columns ...string) error {
	return c.listFlags(ctx, newAdminFlags(command), args, path, nil, nil, tableSpec{columns: columns})
}

func (c *adminCLI) printRows(body []byte, spec tableSpec) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber() // sizes must not be rounded through float64
	var document any
	if err := decoder.Decode(&document); err != nil {
		return fmt.Errorf("decode admin API response: %w", err)
	}
	envelope, _ := document.(map[string]any)
	if spec.rows != "" {
		document = envelope[spec.rows]
	}
	records, ok := document.([]any)
	if !ok && document != nil {
		return errors.New("decode admin API response: expected a list")
	}
	header := make([]string, len(spec.columns))
	fields := make([]string, len(spec.columns))
	for i, column := range spec.columns {
		header[i], fields[i], _ = strings.Cut(column, "=")
	}
	rows := make([][]string, 0, len(records))
	for _, record := range records {
		row := make([]string, len(fields))
		for i, field := range fields {
			row[i] = tableCell(record, field)
		}
		rows = append(rows, row)
	}
	if err := c.printTable(header, rows); err != nil {
		return err
	}
	var resume []string
	for _, marker := range spec.next {
		if value, ok := envelope[marker[0]].(string); ok && value != "" {
			resume = append(resume, marker[1]+": "+value)
		}
	}
	if len(resume) == 0 {
		return nil
	}
	_, err := fmt.Fprintf(c.stdout, "next %s\n", strings.Join(resume, " "))
	return err
}

func tableCell(record any, path string) string {
	for part := range strings.SplitSeq(path, ".") {
		object, ok := record.(map[string]any)
		if !ok {
			return ""
		}
		record = object[part]
	}
	switch value := record.(type) {
	case nil:
		return ""
	case []any:
		parts := make([]string, len(value))
		for i, item := range value {
			parts[i] = fmt.Sprint(item)
		}
		return strings.Join(parts, ",")
	default:
		return fmt.Sprint(value)
	}
}

// requireFlags fails unless every named flag has a non-empty value.
func requireFlags(flags *flag.FlagSet, names ...string) error {
	for _, name := range names {
		if f := flags.Lookup(name); f == nil || f.Value.String() == "" {
			return fmt.Errorf("%s requires --%s", flags.Name(), name)
		}
	}
	return nil
}

// requirePhrase refuses a destructive command without a confirmation. The server
// owns the phrase: it is forwarded verbatim and validated there.
func requirePhrase(command, confirm string) error {
	if confirm == "" {
		return fmt.Errorf("%s is destructive; pass --confirm with the exact confirmation phrase required by the server", command)
	}
	return nil
}

// confirmedID parses "<id> --yes" for a destructive command.
func confirmedID(command, what, consequence string, args []string) (string, error) {
	id, rest, err := takeID(args, what)
	if err != nil {
		return "", err
	}
	flags := newAdminFlags(command)
	yes := flags.Bool("yes", false, "")
	if err := parseAdminFlags(flags, rest); err != nil {
		return "", err
	}
	if !*yes {
		return "", fmt.Errorf("%s is destructive: %s; pass --yes to confirm", command, consequence)
	}
	return id, nil
}

// findRecord returns the record with id from a list route. Delete routes answer
// success for unknown ids, so commands verify first.
func findRecord[T any](ctx context.Context, c *adminCLI, path, what, id string, idOf func(T) string) (T, error) {
	var records []T
	var none T
	if err := c.get(ctx, path, &records); err != nil {
		return none, err
	}
	for _, record := range records {
		if idOf(record) == id {
			return record, nil
		}
	}
	return none, fmt.Errorf("%s %q not found", what, id)
}

func (c *adminCLI) sendJSON(ctx context.Context, method, path string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return c.show(ctx, adminRequest{method: method, path: path, body: body})
}

// deleteRecord calls a delete route that answers without content.
func (c *adminCLI) deleteRecord(ctx context.Context, path, id string) error {
	if _, err := c.call(ctx, adminRequest{method: http.MethodDelete, path: path + "/" + url.PathEscape(id)}); err != nil {
		return err
	}
	return c.printJSON(map[string]any{"ok": true, "deleted": id})
}

// readRegularFile reads a file, refusing a FIFO or device that could block the
// command.
func readRegularFile(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s must be a regular file", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return raw, nil
}

// readList reads a list, either bare or under key. It returns it as written and
// decoded as items.
func readList[T any](path, key string) (any, []T, error) {
	document, err := readDocument(path)
	if err != nil {
		return nil, nil, err
	}
	if mapping, ok := document.(map[string]any); ok && len(mapping) == 1 {
		document = mapping[key]
	}
	list, ok := document.([]any)
	if !ok {
		return nil, nil, fmt.Errorf("the file must hold a list of %s, optionally under '%s'", key, key)
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return nil, nil, fmt.Errorf("encode %s: %w", key, err)
	}
	var items []T
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, nil, fmt.Errorf("parse %s: %w", key, err)
	}
	return list, items, nil
}

// readDocument reads a YAML or JSON file.
func readDocument(path string) (any, error) {
	raw, err := readRegularFile(path)
	if err != nil {
		return nil, err
	}
	var document any
	if err := yaml.Unmarshal(raw, &document); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return document, nil
}

// stringList collects a repeatable flag. An empty value adds nothing, so that
// giving only "" yields an empty list.
type stringList struct {
	values []string
}

func (l *stringList) String() string { return strings.Join(l.values, ",") }

func (l *stringList) Set(value string) error {
	if value != "" {
		l.values = append(l.values, value)
	}
	return nil
}

func (l *stringList) list() []string { return append([]string{}, l.values...) }

// patternList is a stringList that refuses an empty value: the server reads an
// empty pattern list as "*", so an unset shell variable would grant everything.
type patternList struct{ stringList }

var errEmptyPattern = errors.New(`an empty pattern is not allowed; use "*" to match everything`)

func (l *patternList) Set(value string) error {
	if strings.TrimSpace(value) == "" {
		return errEmptyPattern
	}
	return l.stringList.Set(value)
}
