// Package selection decides which Home Assistant entities ha-bridge sends.
package selection

import (
	"fmt"
	"math"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/omnismith-apps/ha-bridge/internal/hass"
)

// Rules are the patterns of the user. A pattern is a glob on the entity id.
type Rules struct {
	Include, Exclude []string
}

// neverDomains are the domains that hold the location of a person. ha-bridge never sends them.
var neverDomains = []string{"person", "device_tracker", "zone"}

// defaultDomains are the domains that ha-bridge sends without a pattern.
var defaultDomains = []string{
	"sensor", "binary_sensor", "switch", "climate", "input_boolean", "input_number",
	"light", "cover", "lock", "water_heater", "fan",
}

// Validate checks the patterns. A bad pattern never matches, so an
// exclude pattern with a mistake would keep an entity that the user wants out.
func (r Rules) Validate() error {
	for _, p := range slices.Concat(r.Include, r.Exclude) {
		if _, err := path.Match(p, ""); err != nil {
			return fmt.Errorf("the pattern %q is not valid", p)
		}
	}
	return nil
}

// Selected tells whether ha-bridge sends an entity. The entry is nil when the
// entity has no registry entry. The rules apply in this order:
//
//  1. The domains person, device_tracker and zone are never sent.
//  2. An exclude pattern removes the entity.
//  3. An include pattern adds the entity.
//  4. The default set adds the entity.
func Selected(r Rules, entry *hass.EntityEntry, st hass.State) bool {
	id := st.EntityID
	if id == "" && entry != nil {
		id = entry.EntityID
	}
	domain, _, _ := strings.Cut(id, ".")
	if slices.Contains(neverDomains, domain) {
		return false
	}
	if matchAny(r.Exclude, id) {
		return false
	}
	if matchAny(r.Include, id) {
		return true
	}
	return inDefaultSet(domain, entry, st)
}

// inDefaultSet applies the default rules to an entity that no pattern matched.
func inDefaultSet(domain string, entry *hass.EntityEntry, st hass.State) bool {
	if entry != nil && (entry.DisabledBy != "" || entry.EntityCategory != "") {
		return false
	}
	if !slices.Contains(defaultDomains, domain) {
		return false
	}
	if domain != "sensor" {
		return true
	}
	if class, _ := st.Attributes["state_class"].(string); class != "" {
		return true
	}
	if class, _ := st.Attributes["device_class"].(string); class == "enum" {
		return true
	}
	return isNumber(st.State)
}

// isNumber tells whether a state is a finite number.
func isNumber(s string) bool {
	f, err := strconv.ParseFloat(s, 64)
	return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
}

func matchAny(patterns []string, id string) bool {
	for _, p := range patterns {
		if ok, err := path.Match(p, id); err == nil && ok {
			return true
		}
	}
	return false
}

// Select returns the sorted ids of the entities that ha-bridge sends. It
// looks at each entity that has a state.
func Select(r Rules, snap hass.Snapshot) []string {
	entries := make(map[string]*hass.EntityEntry, len(snap.Entities))
	for i := range snap.Entities {
		entries[snap.Entities[i].EntityID] = &snap.Entities[i]
	}
	var out []string
	for _, st := range snap.States {
		if Selected(r, entries[st.EntityID], st) {
			out = append(out, st.EntityID)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}
