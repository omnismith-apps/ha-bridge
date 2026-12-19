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

// fileName is the file in the data folder that holds the id of the site.
const fileName = "site_id"

// Resolve returns the id of the site and stores it in the data folder. It
// uses the first id that it finds in this order:
//
//  1. The file site_id in the data folder. A later start keeps the id, even
//     when core.uuid is not readable at that start.
//  2. The id of the Home Assistant installation in core.uuid. A reinstall of
//     the add-on deletes the data folder and finds the same site record again.
//  3. A new random version 4 UUID.
//
// An empty coreUUIDPath skips the second step.
func Resolve(coreUUIDPath, dataDir string) (string, error) {
	if id := readStored(dataDir); id != "" {
		return id, nil
	}
	id := ""
	if coreUUIDPath != "" {
		id = readCoreUUID(coreUUIDPath)
	}
	if id == "" {
		var err error
		if id, err = newUUID(); err != nil {
			return "", fmt.Errorf("make a site id: %w", err)
		}
	}
	if err := store(dataDir, id); err != nil {
		return "", err
	}
	return id, nil
}

// Lookup returns the id of the site when one exists, in the order of Resolve. It never writes.
func Lookup(coreUUIDPath, dataDir string) (string, bool) {
	if id := readStored(dataDir); id != "" {
		return id, true
	}
	if coreUUIDPath != "" {
		if id := readCoreUUID(coreUUIDPath); id != "" {
			return id, true
		}
	}
	return "", false
}

// readStored reads the file site_id. It returns "" when it cannot.
func readStored(dataDir string) string {
	raw, err := os.ReadFile(filepath.Join(dataDir, fileName)) //nolint:gosec // the path is the data folder of the add-on
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

// store writes the file site_id. It writes a temporary file first, so that a crash never leaves half an id.
func store(dataDir, id string) error {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return fmt.Errorf("make the data folder: %w", err)
	}
	path := filepath.Join(dataDir, fileName)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(id+"\n"), 0o600); err != nil {
		return fmt.Errorf("store the site id: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("store the site id: %w", err)
	}
	return nil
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
