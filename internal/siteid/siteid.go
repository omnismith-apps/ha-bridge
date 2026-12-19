// Package siteid finds the id of the site. The id is the key of the site record.
package siteid

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// fileName is the file in the data folder that holds a generated id.
const fileName = "site_id"

// Resolve returns the id of the site. It reads the id of the Home Assistant
// installation from coreUUIDPath, so that an add-on that is installed again
// finds the same site record. When that file is missing or not valid, it uses
// the id in the data folder. When there is none, it makes a random version 4
// UUID and stores it. An empty coreUUIDPath skips the first step.
func Resolve(coreUUIDPath, dataDir string) (string, error) {
	if id, ok := Lookup(coreUUIDPath, dataDir); ok {
		return id, nil
	}
	id, err := newUUID()
	if err != nil {
		return "", fmt.Errorf("make a site id: %w", err)
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return "", fmt.Errorf("make the data folder: %w", err)
	}
	path := filepath.Join(dataDir, fileName)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(id+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("store the site id: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", fmt.Errorf("store the site id: %w", err)
	}
	return id, nil
}

// Lookup returns the id of the site when one exists. It never writes.
func Lookup(coreUUIDPath, dataDir string) (string, bool) {
	if coreUUIDPath != "" {
		if id := readCoreUUID(coreUUIDPath); id != "" {
			return id, true
		}
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, fileName)) //nolint:gosec // the path is the data folder of the add-on
	if err != nil {
		return "", false
	}
	if id := strings.TrimSpace(string(raw)); id != "" {
		return id, true
	}
	return "", false
}

// readCoreUUID reads the file core.uuid of Home Assistant. It returns "" when it cannot.
func readCoreUUID(path string) string {
	raw, err := os.ReadFile(path) //nolint:gosec // the path is a fixed location or a test file
	if err != nil {
		return ""
	}
	var doc struct {
		Data struct {
			UUID string `json:"uuid"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return ""
	}
	return strings.TrimSpace(doc.Data.UUID)
}

// newUUID makes a random version 4 UUID.
func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}
