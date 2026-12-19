package model_test

import (
	"math"
	"strings"
	"testing"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/hass"
	"github.com/omnismith-apps/ha-bridge/internal/model"
)

func TestKeys(t *testing.T) {
	if got := model.SiteKey("site-1"); got != "site-1" {
		t.Errorf("SiteKey = %q", got)
	}
	if got := model.DeviceKey("site-1", "dev-9"); got != "site-1:dev-9" {
		t.Errorf("DeviceKey = %q", got)
	}
	entry := &hass.EntityEntry{ID: "reg-42", EntityID: "sensor.a"}
	if got := model.EntityKey("site-1", entry, "sensor.a"); got != "site-1:reg-42" {
		t.Errorf("EntityKey with entry = %q, want the registry id and not the entity id", got)
	}
	if got := model.EntityKey("site-1", nil, "sensor.b"); got != "site-1:sensor.b" {
		t.Errorf("EntityKey without entry = %q", got)
	}
	// A rename changes the entity id and keeps the key.
	renamed := &hass.EntityEntry{ID: "reg-42", EntityID: "sensor.renamed"}
	if model.EntityKey("site-1", entry, "sensor.a") != model.EntityKey("site-1", renamed, "sensor.renamed") {
		t.Error("a rename must keep the key")
	}
}

func TestKindOf(t *testing.T) {
	cases := []struct {
		entityID string
		attrs    map[string]any
		want     model.Kind
	}{
		{"binary_sensor.x", nil, model.KindOnOff},
		{"switch.x", nil, model.KindOnOff},
		{"input_boolean.x", nil, model.KindOnOff},
		{"light.x", nil, model.KindOnOff},
		{"fan.x", nil, model.KindOnOff},
		{"climate.x", nil, model.KindOther},
		{"cover.x", nil, model.KindOther},
		{"lock.x", nil, model.KindOther},
		{"water_heater.x", nil, model.KindOther},
		{"input_number.x", nil, model.KindNumeric},
		{"sensor.x", nil, model.KindNumeric},
		{"sensor.x", map[string]any{"device_class": "temperature"}, model.KindNumeric},
		{"sensor.x", map[string]any{"device_class": "enum"}, model.KindOther},
		{"update.x", nil, model.KindOther},
		{"button.x", nil, model.KindOther},
	}
	for _, c := range cases {
		if got := model.KindOf(c.entityID, hass.State{EntityID: c.entityID, Attributes: c.attrs}); got != c.want {
			t.Errorf("KindOf(%s, %v) = %v, want %v", c.entityID, c.attrs, got, c.want)
		}
	}
}

func TestClassify_OddStates(t *testing.T) {
	for _, s := range []string{"12,5", "NaN", "nan", "", "unknown", "unavailable", "abc", "Inf", "-Inf", "+Inf", "Infinity", " 12", "12 ", "1.2.3", "on"} {
		if f, ok := model.Numeric(s); ok {
			t.Errorf("Numeric(%q) = %v, true; want false", s, f)
		}
	}
	good := map[string]float64{"-3.375": -3.375, "0": 0, "12": 12, "1e3": 1000, "+5": 5, ".5": 0.5, "21.50": 21.5}
	for s, want := range good {
		if f, ok := model.Numeric(s); !ok || f != want {
			t.Errorf("Numeric(%q) = %v, %v; want %v, true", s, f, ok, want)
		}
	}

	for s, want := range map[string]int{"on": 1, "off": 0} {
		if v, ok := model.OnOff(s); !ok || v != want {
			t.Errorf("OnOff(%q) = %v, %v", s, v, ok)
		}
	}
	for _, s := range []string{"", "ON", "open", "closed", "locked", "unknown", "unavailable", "heat", "1", "true"} {
		if v, ok := model.OnOff(s); ok {
			t.Errorf("OnOff(%q) = %v, true; want false", s, v)
		}
	}

	for s, want := range map[string]bool{"unavailable": true, "unknown": true, "on": false, "": false, "21.5": false} {
		if got := model.Unavailable(s); got != want {
			t.Errorf("Unavailable(%q) = %v", s, got)
		}
	}
}

func TestEntityRecord_BasicFields(t *testing.T) {
	entry := &hass.EntityEntry{ID: "reg-1", EntityID: "sensor.kitchen_temperature", DeviceID: "dev-1"}
	st := hass.State{EntityID: "sensor.kitchen_temperature", State: "21.5", Attributes: map[string]any{
		"friendly_name": "Kitchen Temperature", "device_class": "temperature", "unit_of_measurement": "°C", "state_class": "measurement",
	}}
	rec := model.EntityRecord("site-1", entry, st, map[string]hass.Device{"dev-1": {ID: "dev-1", AreaID: "k"}}, map[string]string{"k": "Kitchen"})
	if rec.Template != catalog.TemplateEntity || rec.Key != "site-1:reg-1" {
		t.Errorf("template/key = %q %q", rec.Template, rec.Key)
	}
	want := map[string]any{
		catalog.AttrName: "Kitchen Temperature", catalog.AttrEntityID: "sensor.kitchen_temperature", catalog.AttrDomain: "sensor",
		catalog.AttrDeviceClass: "temperature", catalog.AttrUnit: "°C", catalog.AttrArea: "Kitchen",
	}
	if len(rec.Attrs) != len(want) {
		t.Errorf("attrs = %v", rec.Attrs)
	}
	for k, v := range want {
		if rec.Attrs[k] != v {
			t.Errorf("attr %s = %v, want %v", k, rec.Attrs[k], v)
		}
	}
}

func TestEntityRecord_NameFallsBackToEntityID(t *testing.T) {
	st := hass.State{EntityID: "switch.pump", State: "on"}
	rec := model.EntityRecord("s", nil, st, nil, nil)
	if rec.Attrs[catalog.AttrName] != "switch.pump" || rec.Key != "s:switch.pump" {
		t.Errorf("record = %+v", rec)
	}
	for _, empty := range []string{catalog.AttrDeviceClass, catalog.AttrUnit, catalog.AttrArea} {
		if _, ok := rec.Attrs[empty]; ok {
			t.Errorf("empty attribute %s must be left out", empty)
		}
	}
}

func TestEntityRecord_AreaFallsBackToDevice(t *testing.T) {
	areas := map[string]string{"kitchen": "Kitchen", "garage": "Garage"}
	devices := map[string]hass.Device{"dev-1": {ID: "dev-1", AreaID: "garage"}}
	st := hass.State{EntityID: "sensor.a", State: "1"}

	own := &hass.EntityEntry{ID: "r1", EntityID: "sensor.a", DeviceID: "dev-1", AreaID: "kitchen"}
	if got := model.EntityRecord("s", own, st, devices, areas).Attrs[catalog.AttrArea]; got != "Kitchen" {
		t.Errorf("entity area = %v, want Kitchen", got)
	}
	viaDevice := &hass.EntityEntry{ID: "r1", EntityID: "sensor.a", DeviceID: "dev-1"}
	if got := model.EntityRecord("s", viaDevice, st, devices, areas).Attrs[catalog.AttrArea]; got != "Garage" {
		t.Errorf("device area = %v, want Garage", got)
	}
	noArea := &hass.EntityEntry{ID: "r1", EntityID: "sensor.a", DeviceID: "dev-2"}
	if _, ok := model.EntityRecord("s", noArea, st, devices, areas).Attrs[catalog.AttrArea]; ok {
		t.Error("an entity without an area must have no area attribute")
	}
	unknownArea := &hass.EntityEntry{ID: "r1", EntityID: "sensor.a", AreaID: "gone"}
	if _, ok := model.EntityRecord("s", unknownArea, st, devices, areas).Attrs[catalog.AttrArea]; ok {
		t.Error("an unknown area id must give no area attribute")
	}
}

func TestEntityRecord_NeverCopiesOtherAttributes(t *testing.T) {
	st := hass.State{EntityID: "device_tracker.phone", State: "home", Attributes: map[string]any{
		"friendly_name": "Phone", "latitude": 10.5, "longitude": 20.5, "gps_accuracy": 5, "source_type": "gps", "battery": 80,
	}}
	rec := model.EntityRecord("s", nil, st, nil, nil)
	for k, v := range rec.Attrs {
		low := strings.ToLower(k)
		if strings.Contains(low, "lat") || strings.Contains(low, "lon") || strings.Contains(low, "gps") {
			t.Errorf("attribute %q leaks location data", k)
		}
		if s, ok := v.(string); ok && (strings.Contains(s, "10.5") || strings.Contains(s, "20.5")) {
			t.Errorf("value %q leaks location data", s)
		}
	}
	for k := range rec.Attrs {
		switch k {
		case catalog.AttrName, catalog.AttrEntityID, catalog.AttrDomain:
		default:
			t.Errorf("unexpected attribute %q", k)
		}
	}
}

func TestSiteRecord(t *testing.T) {
	cfg := hass.Config{LocationName: "Test Home", Version: "2026.8.3"}
	rec := model.SiteRecord("site-1", cfg, "", "0.1.0")
	if rec.Template != catalog.TemplateSite || rec.Key != "site-1" {
		t.Errorf("template/key = %q %q", rec.Template, rec.Key)
	}
	if rec.Attrs[catalog.AttrName] != "Test Home" || rec.Attrs[catalog.AttrVersion] != "2026.8.3" || rec.Attrs[catalog.AttrAddonVersion] != "0.1.0" {
		t.Errorf("attrs = %v", rec.Attrs)
	}
	if got := model.SiteRecord("site-1", cfg, "My site", "0.1.0").Attrs[catalog.AttrName]; got != "My site" {
		t.Errorf("the option site_name must win, got %v", got)
	}
	if got := model.SiteRecord("site-1", hass.Config{}, "", "0.1.0").Attrs[catalog.AttrName]; got != "Home Assistant" {
		t.Errorf("fallback name = %v", got)
	}
}

func TestDeviceRecord(t *testing.T) {
	areas := map[string]string{"garage": "Garage"}
	d := hass.Device{ID: "dev-1", Name: "Climate Node", NameByUser: "", Manufacturer: "Acme", Model: "CN6", AreaID: "garage"}
	rec := model.DeviceRecord("site-1", d, areas)
	if rec.Template != catalog.TemplateDevice || rec.Key != "site-1:dev-1" {
		t.Errorf("template/key = %q %q", rec.Template, rec.Key)
	}
	want := map[string]any{catalog.AttrName: "Climate Node", catalog.AttrManufacturer: "Acme", catalog.AttrModel: "CN6", catalog.AttrArea: "Garage"}
	if len(rec.Attrs) != len(want) {
		t.Errorf("attrs = %v", rec.Attrs)
	}
	for k, v := range want {
		if rec.Attrs[k] != v {
			t.Errorf("attr %s = %v, want %v", k, rec.Attrs[k], v)
		}
	}
	d.NameByUser = "Garage Climate"
	if got := model.DeviceRecord("site-1", d, areas).Attrs[catalog.AttrName]; got != "Garage Climate" {
		t.Errorf("the name set by the user must win, got %v", got)
	}
	bare := model.DeviceRecord("site-1", hass.Device{ID: "dev-2"}, nil)
	if bare.Attrs[catalog.AttrName] != "dev-2" || len(bare.Attrs) != 1 {
		t.Errorf("bare device attrs = %v", bare.Attrs)
	}
}

func TestClimateValues(t *testing.T) {
	st := hass.State{EntityID: "climate.x", State: "heat", Attributes: map[string]any{"current_temperature": 21.5, "temperature": 22.0}}
	cur, target, okC, okT := model.ClimateValues(st)
	if !okC || !okT || cur != 21.5 || target != 22 {
		t.Errorf("got %v %v %v %v", cur, target, okC, okT)
	}
	st.Attributes = map[string]any{"current_temperature": 19.0}
	if _, _, okC, okT := model.ClimateValues(st); !okC || okT {
		t.Errorf("only the current temperature is set: %v %v", okC, okT)
	}
	st.Attributes = map[string]any{"current_temperature": nil, "temperature": "abc"}
	if _, _, okC, okT := model.ClimateValues(st); okC || okT {
		t.Errorf("null and text values are not temperatures: %v %v", okC, okT)
	}
	st.Attributes = map[string]any{"current_temperature": math.NaN(), "temperature": "23.5"}
	cur, target, okC, okT = model.ClimateValues(st)
	if okC || !okT || target != 23.5 {
		t.Errorf("NaN is no temperature, a numeric string is: %v %v %v %v", cur, target, okC, okT)
	}
	if _, _, okC, okT := model.ClimateValues(hass.State{}); okC || okT {
		t.Error("no attributes, no values")
	}
}

func TestFormatValue(t *testing.T) {
	cases := map[float64]string{
		34.2000007629395: "34.200001",
		18.25:            "18.25",
		0:                "0",
		-3.375:           "-3.375",
		21:               "21",
		100:              "100",
		1e-9:             "0",
		-1e-9:            "0",
		12345.6789012:    "12345.678901",
		1e15:             "1000000000000000",
	}
	for in, want := range cases {
		if got := model.FormatValue(in); got != want {
			t.Errorf("FormatValue(%v) = %q, want %q", in, got, want)
		}
	}
	if got := model.FormatValue(math.Copysign(0, -1)); got != "0" {
		t.Errorf("negative zero = %q", got)
	}
}
