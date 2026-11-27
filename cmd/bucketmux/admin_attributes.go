package main

// Bucket notifications and object tags. Both are replaced as a whole, so losing
// what is stored needs --yes, and nothing changes when it cannot be read.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

const objectTagsPath = "/admin/api/object-tags"

// notificationTarget mirrors one notification of the admin API.
type notificationTarget struct {
	ID     string   `json:"id"`
	HookID string   `json:"hook_id"`
	Events []string `json:"events"`
	Prefix string   `json:"prefix,omitempty"`
	Suffix string   `json:"suffix,omitempty"`
}

// lostNotifications names the stored notifications that next does not repeat.
func lostNotifications(current, next []notificationTarget) []string {
	same := func(a notificationTarget) func(notificationTarget) bool {
		events := slices.Compact(slices.Sorted(slices.Values(a.Events)))
		return func(b notificationTarget) bool {
			return a.ID == b.ID && a.HookID == b.HookID && a.Prefix == b.Prefix && a.Suffix == b.Suffix &&
				slices.Equal(events, slices.Compact(slices.Sorted(slices.Values(b.Events))))
		}
	}
	var lost []string
	for _, notification := range current {
		if !slices.ContainsFunc(next, same(notification)) {
			lost = append(lost, fmt.Sprintf("notification %q to hook %q is removed or changed", notification.ID, notification.HookID))
		}
	}
	return lost
}

func (c *adminCLI) bucketNotifications(ctx context.Context, args []string) error {
	if asksHelp(args) {
		return errHelp
	}
	if len(args) == 0 || !slices.Contains([]string{"get", "set", "clear"}, args[0]) {
		return unknownCommand("buckets notifications")
	}
	action := args[0]
	name, rest, err := takeID(args[1:], "bucket name")
	if err != nil {
		return err
	}
	path := bucketsPath + "/" + url.PathEscape(name) + "/notifications"
	flags := newAdminFlags("buckets notifications " + action)
	if action == "get" {
		return c.listFlags(ctx, flags, rest, path, nil, nil, tableSpec{rows: "notifications", columns: []string{"ID=id", "HOOK=hook_id", "EVENTS=events", "PREFIX=prefix", "SUFFIX=suffix"}})
	}
	yes := flags.Bool("yes", false, "")
	file := new(string)
	if action == "set" {
		file = flags.String("file", "", "")
	}
	if err := parseAdminFlags(flags, rest); err != nil {
		return err
	}
	// The file is sent as written, so the server rejects unknown fields.
	var declared any
	var next []notificationTarget
	if action == "set" {
		if err := requireFlags(flags, "file"); err != nil {
			return err
		}
		if declared, next, err = readList[notificationTarget](*file, "notifications"); err != nil {
			return err
		}
	}
	if !*yes {
		var current struct {
			Notifications []notificationTarget `json:"notifications"`
		}
		if err := c.get(ctx, path, &current); err != nil {
			return err
		}
		if err := needsYes(lostNotifications(current.Notifications, next)); err != nil {
			return err
		}
	}
	if action == "clear" {
		return c.show(ctx, adminRequest{method: http.MethodDelete, path: path})
	}
	return c.sendJSON(ctx, http.MethodPut, path, map[string]any{"notifications": declared})
}

// pairs collects a repeatable name=value flag, keeping both parts as written.
type pairs struct{ values map[string]string }

func (p *pairs) String() string { return "" }

func (p *pairs) Set(raw string) error {
	name, value, ok := strings.Cut(raw, "=")
	if _, repeated := p.values[name]; !ok || name == "" || repeated {
		return errKeyValue
	}
	if p.values == nil {
		p.values = map[string]string{}
	}
	p.values[name] = value
	return nil
}

// fields returns the pairs as repeated form fields.
func (p *pairs) fields(field string) [][2]string {
	var out [][2]string
	for _, name := range slices.Sorted(maps.Keys(p.values)) {
		out = append(out, [2]string{field, name + "=" + p.values[name]})
	}
	return out
}

// changeTags sets or deletes the tags of an object.
func (c *adminCLI) changeTags(ctx context.Context, command string, args []string, set bool) error {
	f := newObjectFlags(command, true)
	yes := f.set.Bool("yes", false, "")
	var tags pairs
	if set {
		f.set.Var(&tags, "tag", "")
	}
	if err := f.parse(args); err != nil {
		return err
	}
	if set && len(tags.values) == 0 {
		return errors.New("objects set-tags requires --tag key=value; use 'objects delete-tags' to remove every tag")
	}
	if !*yes {
		body, err := c.call(ctx, adminRequest{method: http.MethodGet, path: objectTagsPath, query: f.query()})
		if err != nil {
			return err
		}
		var current struct {
			Tags map[string]string `json:"tags"`
		}
		if err := decodeResponse(body, &current); err != nil {
			return err
		}
		var lost []string
		for _, name := range slices.Sorted(maps.Keys(current.Tags)) {
			if value, kept := tags.values[name]; !kept || value != current.Tags[name] {
				lost = append(lost, fmt.Sprintf("tag %q is removed or changed", name))
			}
		}
		if err := needsYes(lost); err != nil {
			return err
		}
	}
	if !set {
		return c.sendJSON(ctx, http.MethodDelete, objectTagsPath, f.body(map[string]any{}))
	}
	return c.sendJSON(ctx, http.MethodPut, objectTagsPath, f.body(map[string]any{"tags": tags.values}))
}
