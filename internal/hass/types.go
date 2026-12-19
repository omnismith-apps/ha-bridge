// Package hass reads Home Assistant through its WebSocket API.
package hass

import "time"

// State is the state of one Home Assistant entity.
type State struct {
	EntityID    string         `json:"entity_id"`
	State       string         `json:"state"`
	Attributes  map[string]any `json:"attributes"`
	LastChanged time.Time      `json:"last_changed"`
	LastUpdated time.Time      `json:"last_updated"`
}

// KeptAttributes are the attributes of a state that the client keeps. The
// other code of ha-bridge reads only these: the package model (name, device
// class, unit), the package selection (state class, device class) and the
// climate values (current and target temperature). The client drops every
// other attribute when a state enters the add-on. This keeps the memory small,
// and it keeps data such as GPS coordinates out of the process. When the code
// starts to read another attribute, add it here.
var KeptAttributes = []string{
	"friendly_name", "unit_of_measurement", "device_class", "state_class", "current_temperature", "temperature",
}

// trimState returns a copy of a state that has only the kept attributes.
func trimState(st State) State {
	var kept map[string]any
	for _, k := range KeptAttributes {
		if v, ok := st.Attributes[k]; ok {
			if kept == nil {
				kept = make(map[string]any, len(KeptAttributes))
			}
			kept[k] = v
		}
	}
	st.Attributes = kept
	return st
}

// Area is an entry of the area registry.
type Area struct {
	AreaID string `json:"area_id"`
	Name   string `json:"name"`
}

// Device is an entry of the device registry.
type Device struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	NameByUser   string `json:"name_by_user"`
	Manufacturer string `json:"manufacturer"`
	Model        string `json:"model"`
	AreaID       string `json:"area_id"`
}

// EntityEntry is an entry of the entity registry. ID is the stable registry
// id. It does not change when the user renames EntityID.
type EntityEntry struct {
	ID             string `json:"id"`
	EntityID       string `json:"entity_id"`
	DeviceID       string `json:"device_id"`
	AreaID         string `json:"area_id"`
	Platform       string `json:"platform"`
	DisabledBy     string `json:"disabled_by"`
	HiddenBy       string `json:"hidden_by"`
	EntityCategory string `json:"entity_category"`
	Name           string `json:"name"`
	OriginalName   string `json:"original_name"`
}

// Config is the part of the Home Assistant configuration that ha-bridge reads.
type Config struct {
	LocationName string `json:"location_name"`
	TimeZone     string `json:"time_zone"`
	Version      string `json:"version"`
}

// Snapshot is everything that ha-bridge reads from Home Assistant after it connects.
type Snapshot struct {
	Config   Config        `json:"config"`
	Areas    []Area        `json:"areas"`
	Devices  []Device      `json:"devices"`
	Entities []EntityEntry `json:"entities"`
	States   []State       `json:"states"`
}

// Event types that the client sends to its consumer.
const (
	// EventStateChanged reports a state change. The field State is set.
	EventStateChanged = "state_changed"
	// EventRegistryUpdated reports a change in the area, device or entity registry.
	EventRegistryUpdated = "registry_updated"
	// EventReconnected reports a new connection that is ready. The consumer must read the snapshot again.
	EventReconnected = "reconnected"
)

// Event is one message from the client to its consumer.
type Event struct {
	Type  string
	State *StateChange
}

// StateChange is the content of a state_changed event. Old is nil for a new
// entity. New is nil for a removed entity.
type StateChange struct {
	EntityID string
	Old, New *State
}
