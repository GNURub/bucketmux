package main

// WASM plugins and embeddings.

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

const (
	pluginsPath    = "/admin/api/wasm-plugins"
	embeddingsPath = "/admin/api/embeddings"
)

func (c *adminCLI) plugins(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "list":
		return c.simpleList(ctx, "plugins list", rest, pluginsPath, "ID=id", "NAME=name", "ENABLED=enabled", "EVENTS=events", "BUCKETS=bucket_pattern", "SHA256=module_sha256")
	case "validate":
		return c.sendPlugin(ctx, "plugins validate", rest, pluginsPath+"/validate")
	case "install":
		return c.sendPlugin(ctx, "plugins install", rest, pluginsPath)
	case "delete":
		id, err := confirmedID("plugins delete", "plugin id", "its job history is deleted too", rest)
		if err != nil {
			return err
		}
		if _, err := findRecord(ctx, c, pluginsPath, "plugin", id, func(plugin struct {
			ID string `json:"id"`
		}) string {
			return plugin.ID
		}); err != nil {
			return err
		}
		return c.deleteRecord(ctx, pluginsPath, id)
	case "jobs":
		return c.simpleList(ctx, "plugins jobs", rest, "/admin/api/wasm-plugin-jobs", "ID=id", "PLUGIN=plugin_id", "EVENT=event", "BUCKET=bucket", "KEY=key", "STATUS=status", "ATTEMPTS=attempts", "ERROR=last_error")
	default:
		return unknownCommand("plugins")
	}
}

// documentArgument reads the file named by the first argument.
func documentArgument(command string, args []string) (any, []string, error) {
	if asksHelp(args) {
		return nil, nil, errHelp
	}
	if len(args) == 0 || args[0] == "" || args[0][0] == '-' {
		return nil, nil, fmt.Errorf("%s requires a YAML or JSON file as the first argument", command)
	}
	document, err := readDocument(args[0])
	return document, args[1:], err
}

func (c *adminCLI) sendPlugin(ctx context.Context, command string, args []string, path string) error {
	document, rest, err := documentArgument(command, args)
	if err != nil {
		return err
	}
	flags := newAdminFlags(command)
	module := flags.String("module", "", "")
	if err := parseAdminFlags(flags, rest); err != nil {
		return err
	}
	manifest, ok := document.(map[string]any)
	if !ok {
		return errors.New("the plugin manifest must be a mapping")
	}
	if *module != "" {
		code, err := readRegularFile(*module)
		if err != nil {
			return fmt.Errorf("read module: %w", err)
		}
		manifest["module_base64"] = base64.StdEncoding.EncodeToString(code)
	}
	return c.sendJSON(ctx, http.MethodPost, path, manifest)
}

func (c *adminCLI) embeddings(ctx context.Context, args []string) error {
	action, rest := subcommand(args)
	switch action {
	case "capabilities":
		if err := endOfCommand(rest); err != nil {
			return err
		}
		return c.show(ctx, adminRequest{method: http.MethodGet, path: embeddingsPath + "/capabilities"})
	case "list":
		flags := newAdminFlags("embeddings list")
		bucket := flags.String("bucket", "", "")
		key := flags.String("key", "", "")
		if err := parseAdminFlags(flags, rest); err != nil {
			return err
		}
		if err := requireFlags(flags, "bucket", "key"); err != nil {
			return err
		}
		return c.show(ctx, adminRequest{method: http.MethodGet, path: embeddingsPath, query: url.Values{"bucket": {*bucket}, "key": {*key}}})
	case "import", "search":
		path := embeddingsPath
		if action == "search" {
			path += "/search"
		}
		document, rest, err := documentArgument("embeddings "+action, rest)
		if err != nil {
			return err
		}
		if err := endOfCommand(rest); err != nil {
			return err
		}
		return c.sendJSON(ctx, http.MethodPost, path, document)
	default:
		return unknownCommand("embeddings")
	}
}
