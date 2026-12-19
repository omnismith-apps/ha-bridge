package siteid_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/omnismith-apps/ha-bridge/internal/siteid"
)

var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func write(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestResolve_ReadsCoreUUID(t *testing.T) {
	dir := t.TempDir()
	core := filepath.Join(dir, "core.uuid")
	write(t, core, `{"version": 1, "minor_version": 1, "key": "core.uuid", "data": {"uuid": "0123456789abcdef0123456789abcdef"}}`)
	data := filepath.Join(dir, "data")
	got, err := siteid.Resolve(core, data)
	if err != nil {
		t.Fatal(err)
	}
	if got != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("id = %q", got)
	}
	if _, err := os.Stat(filepath.Join(data, "site_id")); err == nil {
		t.Error("the Home Assistant id needs no file of its own")
	}
}

func TestResolve_CreatesAndKeepsGeneratedID(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data") // the folder does not exist yet
	first, err := siteid.Resolve(filepath.Join(t.TempDir(), "missing.uuid"), data)
	if err != nil {
		t.Fatal(err)
	}
	if !uuidV4.MatchString(first) {
		t.Fatalf("id = %q, want a version 4 UUID", first)
	}
	second, err := siteid.Resolve(filepath.Join(t.TempDir(), "missing.uuid"), data)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("ids differ: %q and %q", first, second)
	}
	other, err := siteid.Resolve("", filepath.Join(t.TempDir(), "data"))
	if err != nil {
		t.Fatal(err)
	}
	if other == first {
		t.Fatal("two data folders must give two ids")
	}
	info, err := os.Stat(filepath.Join(data, "site_id"))
	if err != nil || info.Mode().Perm()&0o077 != 0 {
		t.Errorf("site_id: %v, %v", info, err)
	}
}

func TestResolve_UsesTheStoredIDWhenTheCoreFileIsBroken(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(data, "site_id"), "stored-id\n")
	for name, body := range map[string]string{
		"not json":    "{broken",
		"no uuid":     `{"data": {}}`,
		"empty uuid":  `{"data": {"uuid": ""}}`,
		"wrong shape": `[1, 2]`,
	} {
		core := filepath.Join(dir, "core.uuid")
		write(t, core, body)
		got, err := siteid.Resolve(core, data)
		if err != nil || got != "stored-id" {
			t.Errorf("%s: id = %q, err = %v", name, got, err)
		}
	}
}

func TestResolve_ReplacesAnEmptyStoredID(t *testing.T) {
	data := t.TempDir()
	write(t, filepath.Join(data, "site_id"), "  \n")
	got, err := siteid.Resolve("", data)
	if err != nil || !uuidV4.MatchString(got) {
		t.Fatalf("id = %q, err = %v", got, err)
	}
}

func TestResolve_ReportsAnUnwritableDataFolder(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	write(t, file, "x")
	if _, err := siteid.Resolve("", filepath.Join(file, "data")); err == nil {
		t.Fatal("want an error")
	}
}

func TestLookup_ReadsWithoutCreating(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	if id, ok := siteid.Lookup("", data); ok || id != "" {
		t.Fatalf("Lookup = %q, %v", id, ok)
	}
	if _, err := os.Stat(data); err == nil {
		t.Fatal("Lookup must not create the folder")
	}
	created, err := siteid.Resolve("", data)
	if err != nil {
		t.Fatal(err)
	}
	if id, ok := siteid.Lookup("", data); !ok || id != created {
		t.Fatalf("Lookup = %q, %v, want %q", id, ok, created)
	}
}
