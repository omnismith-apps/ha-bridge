package siteid_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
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
	// The id is stored, so that a later start keeps it even when core.uuid is not readable.
	stored, err := os.ReadFile(filepath.Join(data, "site_id")) //nolint:gosec // a file of this test
	if err != nil || strings.TrimSpace(string(stored)) != got {
		t.Errorf("stored id = %q, %v", stored, err)
	}
}

func TestResolve_AnUnreadableCoreFileOnALaterStartKeepsTheStoredID(t *testing.T) {
	dir := t.TempDir()
	core := filepath.Join(dir, "core.uuid")
	data := filepath.Join(dir, "data")
	write(t, core, `{"data": {"uuid": "first-core-id"}}`)
	first, err := siteid.Resolve(core, data)
	if err != nil || first != "first-core-id" {
		t.Fatalf("first start: %q, %v", first, err)
	}
	write(t, core, `{broken`)
	second, err := siteid.Resolve(core, data)
	if err != nil || second != first {
		t.Fatalf("a broken core.uuid changed the id: %q, %v", second, err)
	}
	if err := os.Remove(core); err != nil {
		t.Fatal(err)
	}
	third, err := siteid.Resolve(core, data)
	if err != nil || third != first {
		t.Fatalf("a missing core.uuid changed the id: %q, %v", third, err)
	}
	// The stored id wins. A new id in core.uuid does not change the site.
	write(t, core, `{"data": {"uuid": "other-core-id"}}`)
	if got, _ := siteid.Resolve(core, data); got != first {
		t.Fatalf("id = %q, want the stored id %q", got, first)
	}
}

func TestResolve_ACoreIDFindsTheSameSiteAfterAReinstall(t *testing.T) {
	dir := t.TempDir()
	core := filepath.Join(dir, "core.uuid")
	write(t, core, `{"data": {"uuid": "core-id"}}`)
	a, _ := siteid.Resolve(core, filepath.Join(dir, "data-a"))
	b, _ := siteid.Resolve(core, filepath.Join(dir, "data-b")) // the data folder is new, as after a reinstall
	if a != "core-id" || b != "core-id" {
		t.Fatalf("ids = %q, %q", a, b)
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

func TestLookup_PrefersTheStoredID(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(data, "site_id"), "stored-id\n")
	core := filepath.Join(dir, "core.uuid")
	write(t, core, `{"data": {"uuid": "core-id"}}`)
	if id, ok := siteid.Lookup(core, data); !ok || id != "stored-id" {
		t.Fatalf("Lookup = %q, %v", id, ok)
	}
	if id, ok := siteid.Lookup(core, filepath.Join(dir, "none")); !ok || id != "core-id" {
		t.Fatalf("Lookup without a stored id = %q, %v", id, ok)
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
