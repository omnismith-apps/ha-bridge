package engine_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/omnismith-apps/go-kit/omni/omnitest"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/hass"
	"github.com/omnismith-apps/ha-bridge/internal/hass/hasstest"
	"github.com/omnismith-apps/ha-bridge/internal/queue"
	"github.com/omnismith-apps/ha-bridge/internal/selection"
)

// points returns the observations of the metric ha_value of a record.
func (s *system) points(key string) []omnitest.Observation {
	e := s.entityByKey(key)
	if e == nil {
		return nil
	}
	return s.omni.EntityMetrics(e.ID)[catalog.AttrValue]
}

func parseTime(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatalf("time %q: %v", s, err)
	}
	return ts
}

func TestEndToEnd_FirstRun(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	s.waitFor("19 records", func() bool { return len(s.omni.Entities()) == 19 })

	site := s.entityByKey(siteID)
	if site == nil || site.Values[catalog.AttrName] != "Test Home" || site.Values[catalog.AttrVersion] != "2026.8.3" {
		t.Fatalf("site = %+v", site)
	}
	var devices, entities int
	byTemplate := map[string]int{}
	for _, e := range s.entities() {
		byTemplate[e.TemplateSlug]++
		switch e.TemplateSlug {
		case catalog.TemplateDevice:
			devices++
			if e.Values[catalog.AttrSiteRef] != site.ID {
				t.Errorf("device %s does not point to the site: %v", e.ExternalKey, e.Values)
			}
		case catalog.TemplateEntity:
			entities++
			if e.Values[catalog.AttrSiteRef] != site.ID {
				t.Errorf("entity %s does not point to the site", e.ExternalKey)
			}
			id, _ := e.Values[catalog.AttrEntityID].(string)
			for _, bad := range []string{"person.", "device_tracker.", "update.", "button."} {
				if strings.HasPrefix(id, bad) {
					t.Errorf("a record exists for %s", id)
				}
			}
		}
		if !strings.HasPrefix(e.ExternalKey, siteID) {
			t.Errorf("key %q does not start with the site id", e.ExternalKey)
		}
	}
	if byTemplate[catalog.TemplateSite] != 1 || devices != 5 || entities != 13 {
		t.Fatalf("records per template = %v", byTemplate)
	}

	// An entity with a device points to the device record, and the device record belongs to the site.
	kitchen := s.entityByKey(entityKey(t, s.snap, "sensor.kitchen_temperature"))
	device := s.entityByKey(siteID + ":dev_kitchen_sensor")
	if kitchen == nil || device == nil || kitchen.Values[catalog.AttrDeviceRef] != device.ID {
		t.Fatalf("kitchen = %+v, device = %+v", kitchen, device)
	}
	if kitchen.Values[catalog.AttrArea] != "Kitchen" || kitchen.Values[catalog.AttrUnit] != "°C" || kitchen.Values[catalog.AttrAvailable] != true {
		t.Errorf("kitchen values = %v", kitchen.Values)
	}
	// An entity without a device has no device reference.
	hall := s.entityByKey(entityKey(t, s.snap, "binary_sensor.hall_motion"))
	if hall == nil {
		t.Fatal("no record for the hall motion sensor")
	}
	if _, ok := hall.Values[catalog.AttrDeviceRef]; ok {
		t.Errorf("hall values = %v", hall.Values)
	}

	// Climate: the mode is a text value, the temperatures are metrics.
	climate := s.entityByKey(entityKey(t, s.snap, "climate.kitchen_thermostat"))
	s.waitFor("the climate state", func() bool { return climate != nil && s.omni.EntityValues(climate.ID)[catalog.AttrState] == "heat" })
	s.waitFor("climate temperatures", func() bool {
		m := s.omni.EntityMetrics(climate.ID)
		return len(m[catalog.AttrValue]) > 0 && len(m[catalog.AttrTargetValue]) > 0
	})
	if got := s.omni.EntityMetrics(climate.ID)[catalog.AttrTargetValue][0].Value; got != "22" {
		t.Errorf("target = %q", got)
	}
	// Numeric: a sample. On/off: a first point with 0 or 1.
	s.waitFor("a sample", func() bool { return len(s.points(kitchen.ExternalKey)) > 0 })
	if got := s.points(kitchen.ExternalKey)[0].Value; got != "21.5" {
		t.Errorf("sample = %q", got)
	}
	pump := entityKey(t, s.snap, "switch.kitchen_pump")
	s.waitFor("a pump point", func() bool { return len(s.points(pump)) > 0 })
	if got := s.points(pump)[0].Value; got != "1" {
		t.Errorf("pump point = %q", got)
	}
	// No numeric point for the unavailable sensor. It gets the mark after 5 minutes.
	workshop := entityKey(t, s.snap, "sensor.workshop_temperature")
	s.waitFor("the unavailable mark", func() bool {
		e := s.entityByKey(workshop)
		return e != nil && e.Values[catalog.AttrAvailable] == false
	})
	if got := s.points(workshop); len(got) != 0 {
		t.Errorf("points for an unavailable sensor: %v", got)
	}
	// The enum sensor has a text state and no metric.
	washer := s.entityByKey(entityKey(t, s.snap, "sensor.washer_cycle"))
	s.waitFor("the enum state", func() bool { return washer != nil && s.omni.EntityValues(washer.ID)[catalog.AttrState] == "idle" })
	if got := s.omni.EntityMetrics(washer.ID); len(got) != 0 {
		t.Errorf("metrics for an enum sensor: %v", got)
	}
	_ = s.stop()
}

func TestEndToEnd_OutageThenRecovery(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	s.waitFor("19 records", func() bool { return len(s.omni.Entities()) == 19 })
	motion := entityKey(t, s.snap, "binary_sensor.garage_motion")
	climateKey := entityKey(t, s.snap, "climate.kitchen_thermostat")
	kitchen := entityKey(t, s.snap, "sensor.kitchen_temperature")
	s.waitFor("a first sample", func() bool { return len(s.points(kitchen)) > 0 })

	// The outage starts.
	s.outage.Store(true)
	outageStart := time.Now().UTC()
	base := outageStart.Add(-10 * time.Second).Truncate(time.Microsecond)
	changes := []struct {
		state string
		at    time.Time
	}{{"on", base.Add(1 * time.Second)}, {"off", base.Add(1*time.Second + 200*time.Millisecond)}, {"on", base.Add(2 * time.Second)}}
	for _, c := range changes {
		s.ha.Change("binary_sensor.garage_motion", c.state, c.at)
	}
	modeAt := base.Add(3 * time.Second)
	s.ha.Change("climate.kitchen_thermostat", "off", modeAt)
	// The queue must hold the changes. Nothing may reach Omnismith.
	s.waitFor("the changes in the queue", func() bool {
		items, _ := s.q.Peek(100000)
		var n int
		for _, it := range items {
			if it.Kind == queue.KindMetric && it.Key == motion && len(it.Metrics) == 1 && it.Metrics[0].At.Equal(changes[2].at) {
				n++
			}
		}
		return n == 1
	})
	time.Sleep(150 * time.Millisecond) // samples pile up in the queue
	if s.q.Len() == 0 {
		t.Fatal("the queue is empty during the outage")
	}
	for _, o := range s.points(motion) {
		if parseTime(t, o.UpdatedAt).Equal(changes[0].at) {
			t.Fatal("a point arrived during the outage")
		}
	}
	outageEnd := time.Now().UTC()
	s.outage.Store(false)

	// After the outage, every point arrives with its original time, in order.
	s.waitFor("the points of the outage", func() bool {
		var seen []string
		for _, o := range s.points(motion) {
			ts := parseTime(t, o.UpdatedAt)
			for _, c := range changes {
				if ts.Equal(c.at) {
					seen = append(seen, o.Value)
				}
			}
		}
		return slices.Equal(seen, []string{"1", "0", "1"})
	})
	climate := s.entityByKey(climateKey)
	s.waitFor("the mode of the thermostat", func() bool {
		for _, w := range s.omni.EntityHistory(climate.ID) {
			if w.Slug == catalog.AttrState && w.Value == "off" && w.UpdatedAt != "" && parseTime(t, w.UpdatedAt).Equal(modeAt) {
				return true
			}
		}
		return false
	})
	// The samples of the outage arrived with the times of the samples.
	s.waitFor("samples of the outage", func() bool {
		var n int
		for _, o := range s.points(kitchen) {
			if ts := parseTime(t, o.UpdatedAt); ts.After(outageStart) && ts.Before(outageEnd) {
				n++
			}
		}
		return n >= 2
	})
	// The times of the points of one record never go back, so the order of the queue is the order of arrival.
	var last time.Time
	for _, o := range s.points(kitchen) {
		ts := parseTime(t, o.UpdatedAt)
		if ts.Before(last) {
			t.Fatalf("the point at %v arrived after the point at %v", ts, last)
		}
		last = ts
	}
	if s.q.Dropped() != 0 {
		t.Errorf("Dropped = %d, want 0", s.q.Dropped())
	}
	s.waitFor("a healthy heartbeat", func() bool { return s.q.Len() < 20 })
	_ = s.stop()
}

func TestEndToEnd_HomeAssistantRestart(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	s.waitFor("19 records", func() bool { return len(s.omni.Entities()) == 19 })
	s.waitFor("a drained queue", func() bool { return s.q.Len() == 0 })
	pump := entityKey(t, s.snap, "switch.kitchen_pump")
	s.waitFor("the first pump point", func() bool { return len(s.points(pump)) > 0 })
	time.Sleep(100 * time.Millisecond)
	s.omni.ResetRequests()

	// Home Assistant restarts. The pump turns off while the add-on cannot see it.
	s.ha.DropConnections()
	changed := time.Now().UTC().Add(-time.Second).Truncate(time.Microsecond)
	s.ha.Change("switch.kitchen_pump", "off", changed)
	s.waitFor("the new connection", func() bool { return len(s.ha.Paths()) >= 2 && s.ha.Connections() == 1 })
	s.waitFor("the point for the change", func() bool {
		for _, o := range s.points(pump) {
			if o.Value == "0" && parseTime(t, o.UpdatedAt).Equal(changed) {
				return true
			}
		}
		return false
	})
	time.Sleep(100 * time.Millisecond)

	keys := map[string]int{}
	for _, e := range s.omni.Entities() {
		keys[e.TemplateSlug+"|"+e.ExternalKey]++
	}
	if len(keys) != 19 {
		t.Errorf("records = %d, want 19", len(keys))
	}
	for k, n := range keys {
		if n != 1 {
			t.Errorf("%d records for %s", n, k)
		}
	}
	for _, r := range s.omni.Requests() {
		if r.Method == "PUT" || (r.Method == "POST" && r.Path == "/entities/batch") {
			t.Errorf("records were written again: %s %s", r.Method, r.Path)
		}
		if r.Method == "PATCH" && strings.Contains(r.Body, catalog.AttrName) {
			t.Errorf("a dimension was written again: %s", r.Body)
		}
	}
	_ = s.stop()
}

func TestEndToEnd_NoLocationDataEverSent(t *testing.T) {
	s := newSystem(t, "")
	// Even a pattern that matches everything must not send people or trackers.
	s.startWith(s.ha.URL, haToken, selection.Rules{Include: []string{"*"}})
	s.waitFor("records", func() bool { return len(s.omni.Entities()) >= 19 })
	now := time.Now().UTC()
	s.ha.SetState(hass.State{EntityID: "device_tracker.phone_one", State: "not_home", LastChanged: now,
		Attributes: map[string]any{"latitude": 61.98765, "longitude": 22.34567, "gps_accuracy": 10}})
	s.ha.SetState(hass.State{EntityID: "person.resident_one", State: "not_home", LastChanged: now})
	s.ha.SetState(hass.State{EntityID: "zone.home", State: "1", LastChanged: now, Attributes: map[string]any{"latitude": 61.98765, "longitude": 22.34567}})
	s.ha.Change("switch.kitchen_pump", "off", now)
	s.waitFor("the pump point", func() bool {
		for _, o := range s.points(entityKey(t, s.snap, "switch.kitchen_pump")) {
			if o.Value == "0" {
				return true
			}
		}
		return false
	})
	// A registry change makes the add-on read the snapshot again.
	s.ha.Emit(hasstest.Event{Type: "entity_registry_updated", Data: map[string]any{"action": "update"}})
	time.Sleep(200 * time.Millisecond)

	requests := s.omni.Requests()
	if len(requests) < 20 {
		t.Fatalf("only %d requests: the test would pass for nothing", len(requests))
	}
	for _, r := range requests {
		text := strings.ToLower(r.Path + " " + r.Body)
		for _, bad := range []string{"latitude", "longitude", "gps", "person.", "device_tracker.", "zone.", "resident_one", "phone_one", "61.98765", "22.34567"} {
			if strings.Contains(text, bad) {
				t.Fatalf("a request contains %q: %s %s %s", bad, r.Method, r.Path, r.Body)
			}
		}
	}
	for _, e := range s.entities() {
		for k, v := range e.Values {
			text := strings.ToLower(k + " " + toString(v))
			if strings.Contains(text, "person.") || strings.Contains(text, "device_tracker.") || strings.Contains(text, "latitude") {
				t.Errorf("record %s has the value %s = %v", e.ExternalKey, k, v)
			}
		}
	}
	// With the pattern *, the other domains are in: the update and the button have records.
	if s.entityByKey(entityKey(t, s.snap, "update.garage_node_firmware")) == nil {
		t.Error("the pattern * must add the update entity")
	}
	_ = s.stop()
}

func toString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

// motionChanges makes three changes of the motion sensor with times in the past.
func motionChanges() []struct {
	state string
	at    time.Time
} {
	base := time.Now().UTC().Add(-10 * time.Second).Truncate(time.Microsecond)
	return []struct {
		state string
		at    time.Time
	}{{"on", base.Add(1 * time.Second)}, {"off", base.Add(1*time.Second + 200*time.Millisecond)}, {"on", base.Add(2 * time.Second)}}
}

// seenValues lists the values of the points of a record that have one of the times.
func (s *system) seenValues(t *testing.T, key string, times []time.Time) []string {
	t.Helper()
	var seen []string
	for _, o := range s.points(key) {
		ts := parseTime(t, o.UpdatedAt)
		for _, want := range times {
			if ts.Equal(want) {
				seen = append(seen, o.Value)
			}
		}
	}
	return seen
}

func (s *system) assertOneRecordForEachKey(t *testing.T, want int) {
	t.Helper()
	keys := map[string]int{}
	for _, e := range s.omni.Entities() {
		keys[e.TemplateSlug+"|"+e.ExternalKey]++
	}
	if len(keys) != want {
		t.Errorf("records = %d, want %d", len(keys), want)
	}
	for k, n := range keys {
		if n != 1 {
			t.Errorf("%d records for %s", n, k)
		}
	}
}

// The add-on starts while Omnismith does not answer. It must collect from the first minute.
func TestEndToEnd_StartWhileOmnismithIsDown(t *testing.T) {
	s := newSystem(t, "")
	s.outage.Store(true)
	s.start(s.ha.URL, haToken)
	s.waitFor("the first sync", func() bool { return s.eng.SelectedCount() == 13 })
	if got := s.eng.Unchecked(); got != 19 {
		t.Fatalf("Unchecked = %d, want 19", got)
	}
	outageStart := time.Now().UTC()
	motion := entityKey(t, s.snap, "binary_sensor.garage_motion")
	kitchen := entityKey(t, s.snap, "sensor.kitchen_temperature")
	changes := motionChanges()
	var times []time.Time
	for _, c := range changes {
		s.ha.Change("binary_sensor.garage_motion", c.state, c.at)
		times = append(times, c.at)
	}
	modeAt := time.Now().UTC().Add(-5 * time.Second).Truncate(time.Microsecond)
	s.ha.Change("climate.kitchen_thermostat", "off", modeAt)
	s.waitFor("the changes in the queue", func() bool {
		items, _ := s.q.Peek(100000)
		var n int
		for _, it := range items {
			if it.Kind == queue.KindMetric && it.Key == motion && len(it.Metrics) == 1 && it.Metrics[0].At.Equal(changes[2].at) {
				n++
			}
		}
		return n == 1
	})
	time.Sleep(150 * time.Millisecond) // samples pile up
	if got := len(s.omni.Entities()); got != 0 {
		t.Fatalf("%d records in Omnismith during the outage", got)
	}
	outageEnd := time.Now().UTC()
	s.outage.Store(false)

	s.waitFor("19 records", func() bool { return len(s.omni.Entities()) == 19 })
	s.waitFor("the points of the outage", func() bool { return slices.Equal(s.seenValues(t, motion, times), []string{"1", "0", "1"}) })
	climate := s.entityByKey(entityKey(t, s.snap, "climate.kitchen_thermostat"))
	s.waitFor("the mode with its time", func() bool {
		for _, w := range s.omni.EntityHistory(climate.ID) {
			if w.Slug == catalog.AttrState && w.Value == "off" && w.UpdatedAt != "" && parseTime(t, w.UpdatedAt).Equal(modeAt) {
				return true
			}
		}
		return false
	})
	s.waitFor("samples of the outage", func() bool {
		var n int
		for _, o := range s.points(kitchen) {
			if ts := parseTime(t, o.UpdatedAt); ts.After(outageStart) && ts.Before(outageEnd) {
				n++
			}
		}
		return n >= 2
	})
	s.waitFor("the recheck", func() bool { return s.eng.Unchecked() == 0 })
	time.Sleep(100 * time.Millisecond)
	s.assertOneRecordForEachKey(t, 19)
	if s.q.Dropped() != 0 {
		t.Errorf("Dropped = %d, want 0", s.q.Dropped())
	}
	_ = s.stop()
}

// A restart while Omnismith is down uses the memory of the last run: no record is unknown.
func TestEndToEnd_RestartWhileOmnismithIsDownUsesTheStoredMemory(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	s.waitFor("19 records", func() bool { return len(s.omni.Entities()) == 19 })
	s.waitFor("a drained queue", func() bool { return s.q.Len() == 0 })

	s.outage.Store(true)
	s.restart()
	s.waitFor("the sync after the restart", func() bool { return s.eng.SelectedCount() == 13 })
	if got := s.eng.Unchecked(); got != 0 {
		t.Fatalf("Unchecked = %d: the memory must give every record", got)
	}
	motion := entityKey(t, s.snap, "binary_sensor.garage_motion")
	changes := motionChanges()
	var times []time.Time
	for _, c := range changes {
		s.ha.Change("binary_sensor.garage_motion", c.state, c.at)
		times = append(times, c.at)
	}
	s.waitFor("the changes in the queue", func() bool {
		items, _ := s.q.Peek(100000)
		for _, it := range items {
			if it.Kind == queue.KindRecord {
				t.Errorf("a record was queued after the restart: %+v", it)
			}
		}
		var n int
		for _, it := range items {
			if it.Kind == queue.KindMetric && it.Key == motion && len(it.Metrics) == 1 && it.Metrics[0].At.Equal(changes[2].at) {
				n++
			}
		}
		return n == 1
	})
	s.omni.ResetRequests()
	s.outage.Store(false)
	s.waitFor("the points of the outage", func() bool { return slices.Equal(s.seenValues(t, motion, times), []string{"1", "0", "1"}) })
	for _, r := range s.omni.Requests() {
		if r.Method == "PUT" || (r.Method == "POST" && r.Path == "/entities/batch") {
			t.Errorf("records were written again: %s %s", r.Method, r.Path)
		}
		if r.Method == "GET" && strings.Contains(r.Path, "by-key") {
			t.Errorf("a record was looked up by key: the ids come from the memory: %s", r.Path)
		}
	}
	s.assertOneRecordForEachKey(t, 19)
	if s.q.Dropped() != 0 {
		t.Errorf("Dropped = %d, want 0", s.q.Dropped())
	}
	_ = s.stop()
}
