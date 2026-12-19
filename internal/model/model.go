// Package model maps Home Assistant data to Omnismith records and values.
// It has no input or output. It never copies an attribute of a Home
// Assistant state, except the ones that this package names.
package model

import (
	"math"
	"strconv"
	"strings"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/hass"
)

// SiteKey is the external key of the site record.
func SiteKey(siteID string) string { return siteID }

// DeviceKey is the external key of a device record.
func DeviceKey(siteID, deviceID string) string { return siteID + ":" + deviceID }

// EntityKey is the external key of an entity record. It uses the stable id
// of the registry entry, so a rename of the entity id keeps the record. An
// entity without a registry entry uses its entity id.
func EntityKey(siteID string, entry *hass.EntityEntry, entityID string) string {
	if entry != nil && entry.ID != "" {
		return siteID + ":" + entry.ID
	}
	return siteID + ":" + entityID
}

// Kind tells how ha-bridge writes the state of an entity.
type Kind int

const (
	// KindNumeric states are metric values. ha-bridge samples them.
	KindNumeric Kind = iota
	// KindOnOff states are the metric values 1 and 0. ha-bridge writes every change.
	KindOnOff
	// KindOther states are text values of a record. ha-bridge writes them when they change.
	KindOther
)

// KindOf tells how ha-bridge writes the state of an entity.
// A domain that the default set does not know is KindOther.
func KindOf(entityID string, st hass.State) Kind {
	switch Domain(entityID) {
	case "binary_sensor", "switch", "input_boolean", "light", "fan":
		return KindOnOff
	case "input_number":
		return KindNumeric
	case "sensor":
		if class, _ := st.Attributes["device_class"].(string); class == "enum" {
			return KindOther
		}
		return KindNumeric
	}
	return KindOther
}

// Domain returns the part of an entity id before the first dot.
func Domain(entityID string) string {
	domain, _, _ := strings.Cut(entityID, ".")
	return domain
}

// Numeric reads a state as a finite number. It returns false for NaN,
// infinity, an empty state, the states unknown and unavailable, and a number
// with a comma as the decimal mark.
func Numeric(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

// OnOff reads the states on and off as 1 and 0. Any other state gives false.
func OnOff(s string) (int, bool) {
	switch s {
	case "on":
		return 1, true
	case "off":
		return 0, true
	}
	return 0, false
}

// Unavailable tells whether a state means that the entity gives no value.
func Unavailable(s string) bool { return s == "unavailable" || s == "unknown" }

// FormatValue renders a metric value as a decimal string with at most six decimals.
func FormatValue(f float64) string {
	s := strconv.FormatFloat(f, 'f', 6, 64)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	}
	if s == "-0" || s == "" {
		return "0"
	}
	return s
}

// Record is the dimension data of one Omnismith record. The references to
// other records are not here. The engine adds them.
type Record struct {
	Template, Key string
	Attrs         map[string]any
}

// SiteRecord describes the site. The name is the option site_name. It is
// empty when the user did not set it.
func SiteRecord(siteID string, cfg hass.Config, name, addonVersion string) Record {
	if name == "" {
		name = cfg.LocationName
	}
	if name == "" {
		name = "Home Assistant"
	}
	return newRecord(catalog.TemplateSite, SiteKey(siteID), map[string]string{
		catalog.AttrName:         name,
		catalog.AttrVersion:      cfg.Version,
		catalog.AttrAddonVersion: addonVersion,
	})
}

// DeviceRecord describes a device. The map areas gives the name of each area id.
func DeviceRecord(siteID string, d hass.Device, areas map[string]string) Record {
	name := d.NameByUser
	if name == "" {
		name = d.Name
	}
	if name == "" {
		name = d.ID
	}
	return newRecord(catalog.TemplateDevice, DeviceKey(siteID, d.ID), map[string]string{
		catalog.AttrName:         name,
		catalog.AttrManufacturer: d.Manufacturer,
		catalog.AttrModel:        d.Model,
		catalog.AttrArea:         areas[d.AreaID],
	})
}

// EntityRecord describes an entity. The area is the area of the entity, or
// the area of its device when the entity has none.
func EntityRecord(siteID string, entry *hass.EntityEntry, st hass.State, devices map[string]hass.Device, areas map[string]string) Record {
	name := stringAttr(st, "friendly_name")
	if name == "" {
		name = st.EntityID
	}
	var area string
	if entry != nil {
		area = areas[entry.AreaID]
		if area == "" {
			area = areas[devices[entry.DeviceID].AreaID]
		}
	}
	return newRecord(catalog.TemplateEntity, EntityKey(siteID, entry, st.EntityID), map[string]string{
		catalog.AttrName:        name,
		catalog.AttrEntityID:    st.EntityID,
		catalog.AttrDomain:      Domain(st.EntityID),
		catalog.AttrDeviceClass: stringAttr(st, "device_class"),
		catalog.AttrUnit:        stringAttr(st, "unit_of_measurement"),
		catalog.AttrArea:        area,
	})
}

// newRecord makes a record and leaves out the empty values.
func newRecord(template, key string, attrs map[string]string) Record {
	rec := Record{Template: template, Key: key, Attrs: map[string]any{}}
	for k, v := range attrs {
		if v != "" {
			rec.Attrs[k] = v
		}
	}
	return rec
}

func stringAttr(st hass.State, name string) string {
	s, _ := st.Attributes[name].(string)
	return s
}

// ClimateValues reads the current and the target temperature of a climate entity.
func ClimateValues(st hass.State) (current, target float64, okCurrent, okTarget bool) {
	current, okCurrent = number(st.Attributes["current_temperature"])
	target, okTarget = number(st.Attributes["temperature"])
	return current, target, okCurrent, okTarget
}

// number reads an attribute value as a finite number. The value is a JSON
// number or a numeric string.
func number(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return x, true
	case int:
		return float64(x), true
	case string:
		return Numeric(x)
	}
	return 0, false
}
