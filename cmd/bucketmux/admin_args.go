package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
)

func newAdminFlags(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard) // errors are reported once, by adminMain
	return flags
}

// parseAdminFlags parses flags and rejects positional leftovers.
func parseAdminFlags(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return flag.ErrHelp
		}
		return fmt.Errorf("%s: %w", flags.Name(), safeFlagError(flags, err))
	}
	return noArguments(flags.Args())
}

// safeFlagError rewrites a flag parse error without anything the user typed: a
// mistyped invocation may carry a secret. Only names of defined flags are
// repeated. The messages of the flag package put the value first, so each one is
// matched by how it ends or by its fixed beginning.
func safeFlagError(flags *flag.FlagSet, err error) error {
	message := err.Error()
	for _, fixed := range []string{"flag provided but not defined", "bad flag syntax"} {
		if strings.HasPrefix(message, fixed+":") {
			return errors.New(fixed + " (run 'bucketmux admin help')")
		}
	}
	safe := errors.New("invalid flags (run 'bucketmux admin help')")
	flags.VisitAll(func(defined *flag.Flag) {
		name := "-" + defined.Name
		switch {
		case message == "flag needs an argument: "+name:
			safe = errors.New(message)
		case strings.HasPrefix(message, "invalid boolean value ") && strings.HasSuffix(message, " for "+name+": parse error"):
			safe = fmt.Errorf("invalid value for flag %s: use true or false", name)
		case strings.HasPrefix(message, "invalid value ") && (strings.HasSuffix(message, " for flag "+name+": parse error") || strings.HasSuffix(message, " for flag "+name+": value out of range")):
			safe = fmt.Errorf("invalid value for flag %s", name)
		case strings.HasPrefix(message, "invalid value ") && strings.HasSuffix(message, " for flag "+name+": "+errEmptyPattern.Error()):
			safe = fmt.Errorf("invalid value for flag %s: %w", name, errEmptyPattern)
		case strings.HasPrefix(message, "invalid value ") && strings.HasSuffix(message, " for flag "+name+": "+errKeyValue.Error()):
			safe = fmt.Errorf("invalid value for flag %s: %w", name, errKeyValue)
		}
	})
	return safe
}

var errKeyValue = errors.New("expected key=value")

// errHelp asks for the usage text.
var errHelp = flag.ErrHelp

// asksHelp reports help asked for where a command name or first argument goes.
func asksHelp(args []string) bool { return len(args) > 0 && isHelp(args[0]) }

// takeID splits the leading positional identifier from the remaining flags.
func takeID(args []string, what string) (string, []string, error) {
	if len(args) > 0 && isHelp(args[0]) {
		return "", nil, flag.ErrHelp
	}
	if len(args) == 0 || args[0] == "" || strings.HasPrefix(args[0], "-") || strings.Contains(args[0], "/") {
		return "", nil, fmt.Errorf("a %s is required as the first argument (without '/')", what)
	}
	return args[0], args[1:], nil
}

// subcommand defaults to "list", which keeps 'admin <resource>' working.
func subcommand(args []string) (string, []string) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return "list", args
	}
	return args[0], args[1:]
}

func visitedFlags(flags *flag.FlagSet) map[string]bool {
	visited := map[string]bool{}
	flags.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	return visited
}

// keyValues collects a repeatable key=value flag.
type keyValues map[string]string

func (k keyValues) String() string { return "" }

func (k keyValues) Set(value string) error {
	key, val, ok := strings.Cut(value, "=")
	if !ok || strings.TrimSpace(key) == "" {
		return errKeyValue
	}
	k[strings.TrimSpace(key)] = val
	return nil
}

func (c *adminCLI) printTable(header []string, rows [][]string) error {
	writer := tabwriter.NewWriter(c.stdout, 0, 4, 2, ' ', 0)
	clean := strings.NewReplacer("\t", " ", "\n", " ", "\r", " ", "\x1b", "?")
	for _, row := range append([][]string{header}, rows...) {
		cells := make([]string, len(row))
		for i, cell := range row {
			cells[i] = clean.Replace(cell)
		}
		if _, err := fmt.Fprintln(writer, strings.Join(cells, "\t")); err != nil {
			return err
		}
	}
	return writer.Flush()
}
