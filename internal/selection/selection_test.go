package selection_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/omnismith-apps/ha-bridge/internal/hass"
	"github.com/omnismith-apps/ha-bridge/internal/hass/hasstest"
	"github.com/omnismith-apps/ha-bridge/internal/selection"
)

func snapshot(t *testing.T) hass.Snapshot {
	t.Helper()
	return hasstest.LoadSnapshot(t, "../../testdata/snapshot.json")
}

var defaults = []string{
	"binary_sensor.garage_motion",
	"binary_sensor.garage_node_connectivity",
	"binary_sensor.hall_motion",
	"climate.kitchen_thermostat",
	"sensor.garage_temperature_air",
	"sensor.garage_temperature_floor",
	"sensor.kitchen_humidity",
	"sensor.kitchen_temperature",
	"sensor.living_room_temperature",
	"sensor.washer_cycle",
	"sensor.workshop_temperature",
	"switch.kitchen_heater",
	"switch.kitchen_pump",
}

func TestSelect_DefaultSetOnSnapshot(t *testing.T) {
	got := selection.Select(selection.Rules{}, snapshot(t))
	if !slices.Equal(got, defaults) {
		t.Fatalf("selected:\n got %v\nwant %v", got, defaults)
	}
	for _, id := range got {
		for _, bad := range []string{"person.", "device_tracker.", "update.", "button.", "rssi", "old_temperature"} {
			if strings.Contains(id, bad) {
				t.Errorf("%s must not be selected", id)
			}
		}
	}
}

func TestSelect_IncludeAddsDiagnostic(t *testing.T) {
	got := selection.Select(selection.Rules{Include: []string{"sensor.*_rssi"}}, snapshot(t))
	want := append([]string{"sensor.garage_node_rssi"}, defaults...)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("selected:\n got %v\nwant %v", got, want)
	}
}

func TestSelect_IncludeAddsAnotherDomain(t *testing.T) {
	got := selection.Select(selection.Rules{Include: []string{"update.*", "button.garage_*"}}, snapshot(t))
	for _, id := range []string{"update.garage_node_firmware", "button.garage_node_restart"} {
		if !slices.Contains(got, id) {
			t.Errorf("%s is not selected", id)
		}
	}
	if len(got) != len(defaults)+2 {
		t.Errorf("selected %d entities, want %d", len(got), len(defaults)+2)
	}
}

func TestSelect_ExcludeWinsOverDefaultAndInclude(t *testing.T) {
	r := selection.Rules{
		Include: []string{"sensor.*_rssi", "sensor.garage_*"},
		Exclude: []string{"sensor.garage_*", "switch.kitchen_pump"},
	}
	got := selection.Select(r, snapshot(t))
	for _, id := range got {
		if strings.HasPrefix(id, "sensor.garage_") || id == "switch.kitchen_pump" {
			t.Errorf("%s must be excluded", id)
		}
	}
	if !slices.Contains(got, "switch.kitchen_heater") || !slices.Contains(got, "sensor.kitchen_temperature") {
		t.Errorf("other entities must stay: %v", got)
	}
}

func TestSelect_LocationRuleWinsOverInclude(t *testing.T) {
	snap := snapshot(t)
	snap.States = append(snap.States, hass.State{EntityID: "zone.home", State: "0"})
	got := selection.Select(selection.Rules{Include: []string{"*"}}, snap)
	for _, id := range got {
		for _, domain := range []string{"person.", "device_tracker.", "zone."} {
			if strings.HasPrefix(id, domain) {
				t.Errorf("%s must never be selected", id)
			}
		}
	}
	// Include "*" adds everything else.
	for _, id := range []string{"update.garage_node_firmware", "sensor.garage_node_rssi", "button.garage_node_restart"} {
		if !slices.Contains(got, id) {
			t.Errorf("%s is not selected by include *", id)
		}
	}
	// A direct pattern does not help either.
	got = selection.Select(selection.Rules{Include: []string{"person.resident_one", "device_tracker.phone_one"}}, snapshot(t))
	if !slices.Equal(got, defaults) {
		t.Errorf("selected %v", got)
	}
}

func TestSelect_SensorWithTextStateAndNoStateClassIsSkipped(t *testing.T) {
	st := hass.State{EntityID: "sensor.status_text", State: "all good", Attributes: map[string]any{"friendly_name": "Status"}}
	if selection.Selected(selection.Rules{}, nil, st) {
		t.Error("a text sensor without state_class must be skipped")
	}
	st.State = "12.5"
	if !selection.Selected(selection.Rules{}, nil, st) {
		t.Error("a sensor with a numeric state must be selected")
	}
	st.State = "NaN"
	if selection.Selected(selection.Rules{}, nil, st) {
		t.Error("NaN is not a number")
	}
	st.State = "unknown"
	st.Attributes = map[string]any{"state_class": "total_increasing"}
	if !selection.Selected(selection.Rules{}, nil, st) {
		t.Error("a sensor with a state_class must be selected, whatever its state")
	}
	st.Attributes = map[string]any{"device_class": "enum"}
	if !selection.Selected(selection.Rules{}, nil, st) {
		t.Error("an enum sensor must be selected")
	}
}

func TestSelected_EntryRules(t *testing.T) {
	st := hass.State{EntityID: "switch.pump", State: "on"}
	cases := map[string]struct {
		entry *hass.EntityEntry
		want  bool
	}{
		"no registry entry":   {nil, true},
		"normal entry":        {&hass.EntityEntry{EntityID: "switch.pump"}, true},
		"disabled by user":    {&hass.EntityEntry{EntityID: "switch.pump", DisabledBy: "user"}, false},
		"config category":     {&hass.EntityEntry{EntityID: "switch.pump", EntityCategory: "config"}, false},
		"diagnostic category": {&hass.EntityEntry{EntityID: "switch.pump", EntityCategory: "diagnostic"}, false},
	}
	for name, c := range cases {
		if got := selection.Selected(selection.Rules{}, c.entry, st); got != c.want {
			t.Errorf("%s: got %v, want %v", name, got, c.want)
		}
	}
}

func TestSelected_DefaultDomains(t *testing.T) {
	in := []string{"switch", "climate", "input_boolean", "input_number", "light", "cover", "lock", "water_heater", "fan", "binary_sensor"}
	out := []string{"update", "button", "camera", "sun", "tts", "notify", "event", "automation", "script", "number", "select", "media_player"}
	for _, d := range in {
		if !selection.Selected(selection.Rules{}, nil, hass.State{EntityID: d + ".x", State: "on"}) {
			t.Errorf("domain %s must be in the default set", d)
		}
	}
	for _, d := range out {
		if selection.Selected(selection.Rules{}, nil, hass.State{EntityID: d + ".x", State: "on"}) {
			t.Errorf("domain %s must not be in the default set", d)
		}
	}
}

func TestSelect_ResultIsSortedAndStable(t *testing.T) {
	snap := snapshot(t)
	slices.Reverse(snap.States)
	got := selection.Select(selection.Rules{}, snap)
	if !slices.IsSorted(got) || !slices.Equal(got, defaults) {
		t.Fatalf("selected %v", got)
	}
}

func TestRules_Validate(t *testing.T) {
	if err := (selection.Rules{Include: []string{"sensor.*"}, Exclude: []string{"switch.a?"}}).Validate(); err != nil {
		t.Fatal(err)
	}
	err := selection.Rules{Include: []string{"sensor.[a"}}.Validate()
	if err == nil || !strings.Contains(err.Error(), "sensor.[a") {
		t.Fatalf("error = %v, want it to name the pattern", err)
	}
	if err := (selection.Rules{Exclude: []string{"[x"}}).Validate(); err == nil {
		t.Fatal("a bad exclude pattern must be an error")
	}
}
