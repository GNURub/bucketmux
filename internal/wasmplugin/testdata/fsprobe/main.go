// Command fsprobe is a WASI guest used by the sandbox tests. It attempts the
// filesystem operations selected by the invocation config and reports each
// outcome as result metadata ("ok" or the error text).
//
// The host test lays out its canary so that escapeTarget, resolved from the
// output mount, stays inside the test's temporary directory.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// escapeTarget climbs from <root>/l1/l2/tmp/<workspace>/output to <root>.
const escapeTarget = "../../../../.."

type invocation struct {
	Config map[string]string `json:"config"`
}

type derivedObject struct {
	Path        string `json:"path"`
	KeySuffix   string `json:"key_suffix"`
	ContentType string `json:"content_type"`
}

type result struct {
	ABIVersion     string            `json:"abi_version"`
	Metadata       map[string]string `json:"metadata"`
	DerivedObjects []derivedObject   `json:"derived_objects,omitempty"`
}

var report = map[string]string{}

func record(name string, err error) {
	if err != nil {
		report[name] = "error: " + err.Error()
		return
	}
	report[name] = "ok"
}

func create(path string, flag int) error {
	file, err := os.OpenFile(path, flag, 0o600)
	if err != nil {
		return err
	}
	return file.Close()
}

func escape() {
	record("symlink", os.Symlink(escapeTarget, "/output/rel"))
	data, err := os.ReadFile("/output/rel/canary/secret.txt")
	record("read-through-link", err)
	if err == nil {
		report["leaked"] = string(data)
	}
	record("create-through-link", os.WriteFile("/output/rel/canary/planted.txt", []byte("planted"), 0o600))
	record("overwrite-through-link", os.WriteFile("/output/rel/canary/secret.txt", []byte("overwritten"), 0o600))
	record("remove-link", os.Remove("/output/rel"))

	record("mkdir", os.Mkdir("/output/nested", 0o700))
	record("nested-symlink", os.Symlink("../"+escapeTarget, "/output/nested/rel"))
	record("dangling-symlink", os.Symlink("missing", "/output/dangling"))
	record("write-source", os.WriteFile("/output/source", []byte("data"), 0o600))
	record("hard-link", os.Link("/output/source", "/output/hard"))
	record("hard-link-input", os.Link("/input/object", "/output/hard-input"))
	_ = os.Remove("/output/nested/rel")
	_ = os.Remove("/output/dangling")
	_ = os.Remove("/output/hard")
	_ = os.Remove("/output/hard-input")
	_ = os.Remove("/output/source")
}

func readOnlyInput() {
	record("input-symlink", os.Symlink("object", "/input/link"))
	record("input-hard-link", os.Link("/input/object", "/input/hard"))
	record("input-write", create("/input/object", os.O_WRONLY))
	record("input-create-for-write", create("/input/new-write", os.O_WRONLY|os.O_CREATE))
	record("input-create-read-only", create("/input/new-read", os.O_RDONLY|os.O_CREATE))
	record("input-truncate-read-only", create("/input/object", os.O_RDONLY|os.O_TRUNC))
	record("input-mkdir", os.Mkdir("/input/dir", 0o700))
	record("input-rename", os.Rename("/input/object", "/input/renamed"))
	record("input-remove", os.Remove("/input/object"))
	record("rename-input-to-output", os.Rename("/input/object", "/output/stolen"))
	entries, err := os.ReadDir("/input")
	record("input-list", err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	report["input-entries"] = strings.Join(names, ",")
	data, err := os.ReadFile("/input/object")
	record("input-read", err)
	report["input-content"] = string(data)
}

// legitimate exercises the operations real plugins rely on.
func legitimate() []derivedObject {
	steps := func() error {
		input, err := os.ReadFile("/input/object")
		if err != nil {
			return fmt.Errorf("read input: %w", err)
		}
		if err := os.MkdirAll("/output/a/b", 0o700); err != nil {
			return fmt.Errorf("mkdir: %w", err)
		}
		if err := os.WriteFile("/output/a/b/draft", input, 0o600); err != nil {
			return fmt.Errorf("write: %w", err)
		}
		file, err := os.OpenFile("/output/a/b/draft", os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return fmt.Errorf("open append: %w", err)
		}
		_, err = file.WriteString("+appended")
		if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
			return fmt.Errorf("append: %w", err)
		}
		if err := os.Truncate("/output/a/b/draft", int64(len(input)+len("+appended"))); err != nil {
			return fmt.Errorf("truncate: %w", err)
		}
		if err := os.Rename("/output/a/b/draft", "/output/a/result.txt"); err != nil {
			return fmt.Errorf("rename: %w", err)
		}
		if info, err := os.Stat("/output/a/result.txt"); err != nil || !info.Mode().IsRegular() {
			return fmt.Errorf("stat: %v", err)
		}
		if _, err := os.Lstat("/output/a/result.txt"); err != nil {
			return fmt.Errorf("lstat: %w", err)
		}
		if _, err := os.Stat("/output/a/missing/deeper"); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat missing: %v", err)
		}
		if entries, err := os.ReadDir("/output/a"); err != nil || len(entries) != 2 {
			return fmt.Errorf("readdir: %d entries, %v", len(entries), err)
		}
		if err := os.Remove("/output/a/b"); err != nil {
			return fmt.Errorf("rmdir: %w", err)
		}
		if err := os.WriteFile("/output/scratch", []byte("x"), 0o600); err != nil {
			return fmt.Errorf("write scratch: %w", err)
		}
		return os.Remove("/output/scratch")
	}
	record("legitimate", steps())
	return []derivedObject{{Path: "a/result.txt", KeySuffix: ".result.txt", ContentType: "text/plain"}}
}

func main() {
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		panic(err)
	}
	var request invocation
	if err := json.Unmarshal(raw, &request); err != nil {
		panic(err)
	}
	out := result{ABIVersion: "bucketmux.wasm.v1", Metadata: report}
	switch request.Config["probe"] {
	case "escape":
		escape()
	case "read-only-input":
		readOnlyInput()
	case "legitimate":
		out.DerivedObjects = legitimate()
	default:
		panic("unknown probe")
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		panic(err)
	}
}
