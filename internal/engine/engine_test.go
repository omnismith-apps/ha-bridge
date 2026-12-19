package engine_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omnismith-apps/go-kit/omni"
	"github.com/omnismith-apps/go-kit/omni/omnitest"
	"github.com/omnismith-apps/go-kit/schema"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/engine"
	"github.com/omnismith-apps/ha-bridge/internal/hass"
	"github.com/omnismith-apps/ha-bridge/internal/hass/hasstest"
	"github.com/omnismith-apps/ha-bridge/internal/publish"
	"github.com/omnismith-apps/ha-bridge/internal/queue"
	"github.com/omnismith-apps/ha-bridge/internal/selection"
)

const siteID = "site-1"

var t0 = time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

type env struct {
	t   *testing.T
	srv *omnitest.Server
	c   *omni.Client
	q   *queue.Queue
	ids publish.IDs
	e   *engine.Engine
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newEnv(t *testing.T, rules selection.Rules) *env {
	t.Helper()
	srv := omnitest.New()
	t.Cleanup(srv.Close)
	c, err := omni.New(omni.Settings{BaseURL: srv.URL, Token: omnitest.Token, ProjectID: omnitest.ProjectID, Logger: quiet()})
	if err != nil {
		t.Fatal(err)
	}
	cur, err := c.ReadSchema(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := schema.Apply(context.Background(), c, catalog.Desired(), cur, quiet()); err != nil {
		t.Fatal(err)
	}
	q, err := queue.Open(filepath.Join(t.TempDir(), "queue.db"), 100000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })
	en := &env{t: t, srv: srv, c: c, q: q, ids: publish.NewIDs()}
	en.e = en.newEngine(rules)
	return en
}

// newEngine makes an engine with empty memory on the same queue and project.
func (en *env) newEngine(rules selection.Rules) *engine.Engine {
	return engine.New(engine.Options{
		SiteID: siteID, AddonVersion: "0.1.0", Rules: rules,
		Queue: en.q, IDs: en.ids, Reader: en.c, Log: quiet(),
	})
}

func snapshot(t *testing.T) hass.Snapshot {
	t.Helper()
	return hasstest.LoadSnapshot(t, "../../testdata/snapshot.json")
}

func (en *env) sync(snap hass.Snapshot, now time.Time) {
	en.t.Helper()
	if err := en.e.Sync(context.Background(), snap, now); err != nil {
		en.t.Fatal(err)
	}
}

// drain returns every queued item and removes them.
func (en *env) drain() []queue.Item {
	en.t.Helper()
	items, err := en.q.Peek(1_000_000)
	if err != nil {
		en.t.Fatal(err)
	}
	seqs := make([]uint64, len(items))
	for i, it := range items {
		seqs[i] = it.Seq
	}
	if err := en.q.Ack(seqs...); err != nil {
		en.t.Fatal(err)
	}
	return items
}

// publishAll sends the queue into the fake Omnismith.
func (en *env) publishAll() {
	en.t.Helper()
	p := publish.New(en.q, en.c, en.ids, quiet())
	if _, err := p.Flush(context.Background()); err != nil {
		en.t.Fatal(err)
	}
	if en.q.Len() != 0 {
		en.t.Fatalf("the publisher left %d items", en.q.Len())
	}
}

func ofKind(items []queue.Item, k queue.Kind) []queue.Item {
	var out []queue.Item
	for _, it := range items {
		if it.Kind == k {
			out = append(out, it)
		}
	}
	return out
}

func find(items []queue.Item, k queue.Kind, template, key string) *queue.Item {
	for i := range items {
		if items[i].Kind == k && items[i].Template == template && items[i].Key == key {
			return &items[i]
		}
	}
	return nil
}

func entityKey(t *testing.T, snap hass.Snapshot, entityID string) string {
	t.Helper()
	for _, e := range snap.Entities {
		if e.EntityID == entityID {
			return siteID + ":" + e.ID
		}
	}
	t.Fatalf("no registry entry for %s", entityID)
	return ""
}

func setState(snap *hass.Snapshot, entityID, state string, changed time.Time) {
	for i := range snap.States {
		if snap.States[i].EntityID == entityID {
			snap.States[i].State = state
			snap.States[i].LastChanged = changed
			snap.States[i].LastUpdated = changed
		}
	}
}

func changeEvent(old, next hass.State) hass.Event {
	return hass.Event{Type: hass.EventStateChanged, State: &hass.StateChange{EntityID: next.EntityID, Old: &old, New: &next}}
}

// emit sends a state change of an entity of the snapshot to the engine of the env.
func (en *env) emit(snap *hass.Snapshot, entityID, state string, changed time.Time, now time.Time) {
	en.t.Helper()
	en.emitTo(en.e, snap, entityID, state, changed, now)
}

// emitTo sends a state change of an entity of the snapshot to an engine.
func (en *env) emitTo(e *engine.Engine, snap *hass.Snapshot, entityID, state string, changed time.Time, now time.Time) {
	en.t.Helper()
	for i := range snap.States {
		if snap.States[i].EntityID != entityID {
			continue
		}
		old := snap.States[i]
		next := old
		next.State, next.LastChanged, next.LastUpdated = state, changed, changed
		snap.States[i] = next
		e.Handle(changeEvent(old, next), now)
		return
	}
	en.t.Fatalf("no state for %s", entityID)
}

func metricValues(items []queue.Item, key, slug string) []string {
	var out []string
	for _, it := range items {
		if it.Kind != queue.KindMetric || it.Key != key {
			continue
		}
		for _, m := range it.Metrics {
			if m.Slug == slug {
				out = append(out, m.Value)
			}
		}
	}
	return out
}

func TestEngine_FirstSyncCreatesSiteDevicesEntities(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	items := en.drain()

	records := ofKind(items, queue.KindRecord)
	// 1 site, 5 devices that own selected entities, 13 selected entities.
	if len(records) != 19 {
		t.Fatalf("records = %d, want 19", len(records))
	}
	count := map[string]int{}
	seen := map[string]bool{}
	for _, r := range records {
		count[r.Template]++
		if seen[r.Template+"|"+r.Key] {
			t.Errorf("two record items for %s %s", r.Template, r.Key)
		}
		seen[r.Template+"|"+r.Key] = true
	}
	if count[catalog.TemplateSite] != 1 || count[catalog.TemplateDevice] != 5 || count[catalog.TemplateEntity] != 13 {
		t.Fatalf("records per template = %v", count)
	}
	// The site comes first and devices come before entities: references need the earlier records.
	if records[0].Template != catalog.TemplateSite {
		t.Errorf("first record is %s", records[0].Template)
	}
	lastDevice, firstEntity := -1, len(records)
	for i, r := range records {
		if r.Template == catalog.TemplateDevice {
			lastDevice = i
		}
		if r.Template == catalog.TemplateEntity && i < firstEntity {
			firstEntity = i
		}
	}
	if lastDevice > firstEntity {
		t.Error("an entity record comes before a device record")
	}

	site := find(records, queue.KindRecord, catalog.TemplateSite, siteID)
	if site == nil || site.Attrs[catalog.AttrName] != "Test Home" || site.Attrs[catalog.AttrVersion] != "2026.8.3" || site.Attrs[catalog.AttrAddonVersion] != "0.1.0" {
		t.Fatalf("site record = %+v", site)
	}
	dev := find(records, queue.KindRecord, catalog.TemplateDevice, siteID+":dev_kitchen_sensor")
	if dev == nil || dev.Attrs[catalog.AttrName] != "Kitchen Climate" || dev.Attrs[catalog.AttrManufacturer] != "Acme" || dev.Attrs[catalog.AttrArea] != "Kitchen" {
		t.Fatalf("device record = %+v", dev)
	}
	if ref := dev.Refs[catalog.AttrSiteRef]; ref.Template != catalog.TemplateSite || ref.Key != siteID {
		t.Errorf("device references = %+v", dev.Refs)
	}

	kitchen := find(records, queue.KindRecord, catalog.TemplateEntity, entityKey(t, snap, "sensor.kitchen_temperature"))
	if kitchen == nil {
		t.Fatal("no record for the kitchen temperature")
	}
	if kitchen.Attrs[catalog.AttrEntityID] != "sensor.kitchen_temperature" || kitchen.Attrs[catalog.AttrUnit] != "°C" || kitchen.Attrs[catalog.AttrArea] != "Kitchen" {
		t.Errorf("kitchen attrs = %v", kitchen.Attrs)
	}
	if kitchen.Refs[catalog.AttrSiteRef].Key != siteID || kitchen.Refs[catalog.AttrDeviceRef] != (queue.Ref{Template: catalog.TemplateDevice, Key: siteID + ":dev_kitchen_sensor"}) {
		t.Errorf("kitchen references = %+v", kitchen.Refs)
	}
	if !kitchen.Bools[catalog.AttrAvailable] {
		t.Errorf("a new available entity starts as available: %+v", kitchen.Bools)
	}
	if kitchen.Label != "sensor.kitchen_temperature" {
		t.Errorf("label = %q", kitchen.Label)
	}
	hall := find(records, queue.KindRecord, catalog.TemplateEntity, entityKey(t, snap, "binary_sensor.hall_motion"))
	if hall == nil {
		t.Fatal("no record for the hall motion sensor")
	}
	if _, ok := hall.Refs[catalog.AttrDeviceRef]; ok || hall.Refs[catalog.AttrSiteRef].Key != siteID {
		t.Errorf("an entity without a device has only the site reference: %+v", hall.Refs)
	}
	workshop := find(records, queue.KindRecord, catalog.TemplateEntity, entityKey(t, snap, "sensor.workshop_temperature"))
	if workshop == nil || workshop.Bools[catalog.AttrAvailable] {
		t.Errorf("an unavailable entity must not start as available: %+v", workshop)
	}

	// Never a person, a tracker, an update, a button or a diagnostic entity.
	for _, id := range []string{"person.resident_one", "device_tracker.phone_one", "update.garage_node_firmware", "button.garage_node_restart", "sensor.garage_node_rssi", "sensor.kitchen_old_temperature"} {
		if find(records, queue.KindRecord, catalog.TemplateEntity, entityKey2(snap, id)) != nil {
			t.Errorf("%s must not have a record", id)
		}
	}
	for _, it := range items {
		for _, v := range it.Attrs {
			if strings.Contains(v, "person.") || strings.Contains(v, "device_tracker.") {
				t.Errorf("item %+v mentions a person or a tracker", it)
			}
		}
	}

	// States of entities with a text state, and the first point of each on/off entity.
	states := ofKind(items, queue.KindState)
	climate := find(states, queue.KindState, catalog.TemplateEntity, entityKey(t, snap, "climate.kitchen_thermostat"))
	if climate == nil || climate.Attrs[catalog.AttrState] != "heat" {
		t.Fatalf("climate state = %+v", climate)
	}
	if wash := find(states, queue.KindState, catalog.TemplateEntity, entityKey(t, snap, "sensor.washer_cycle")); wash == nil || wash.Attrs[catalog.AttrState] != "idle" {
		t.Errorf("enum state = %+v", wash)
	}
	if got := metricValues(items, entityKey(t, snap, "switch.kitchen_pump"), catalog.AttrValue); !slices.Equal(got, []string{"1"}) {
		t.Errorf("first point of the pump = %v", got)
	}
}

// entityKey2 is entityKey for entities that the test expects to find, or not.
func entityKey2(snap hass.Snapshot, entityID string) string {
	for _, e := range snap.Entities {
		if e.EntityID == entityID {
			return siteID + ":" + e.ID
		}
	}
	return siteID + ":" + entityID
}

func TestEngine_SyncTwiceOnTheSameEngineWritesNothingNew(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	en.sync(snap, t0.Add(time.Minute))
	items := en.drain()
	if len(ofKind(items, queue.KindRecord)) != 0 || len(ofKind(items, queue.KindState)) != 0 {
		t.Fatalf("a second sync of an unchanged snapshot wrote: %+v", items)
	}
	if len(items) != 0 {
		t.Errorf("a second sync pushed %d items, want 0", len(items))
	}
}

func TestEngine_RestartWritesNoDimensions(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.publishAll()
	if len(en.srv.Entities()) != 19 {
		t.Fatalf("records in Omnismith = %d", len(en.srv.Entities()))
	}

	// A new process: empty memory, the same project, the same snapshot.
	en.srv.ResetRequests()
	second := en.newEngine(selection.Rules{})
	if err := second.Sync(context.Background(), snap, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	items := en.drain()
	if got := len(ofKind(items, queue.KindRecord)); got != 0 {
		t.Errorf("a restart wrote %d records, want 0", got)
	}
	if got := len(ofKind(items, queue.KindState)); got != 0 {
		t.Errorf("a restart wrote %d state updates, want 0", got)
	}
	for _, r := range en.srv.Requests() {
		if r.Method != "GET" {
			t.Errorf("a restart sent %s %s", r.Method, r.Path)
		}
	}
	if len(en.srv.Entities()) != 19 {
		t.Errorf("records in Omnismith = %d, want 19: no duplicates", len(en.srv.Entities()))
	}
}

func TestEngine_RestartWritesOnlyWhatChanged(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.publishAll()

	// While the add-on was down: the user renamed a sensor and the thermostat changed its mode.
	for i := range snap.States {
		switch snap.States[i].EntityID {
		case "sensor.kitchen_temperature":
			snap.States[i].Attributes = map[string]any{"state_class": "measurement", "device_class": "temperature", "unit_of_measurement": "°C", "friendly_name": "Kitchen Air"}
		case "climate.kitchen_thermostat":
			snap.States[i].State = "off"
			snap.States[i].LastChanged = t0.Add(30 * time.Minute)
		}
	}
	second := en.newEngine(selection.Rules{})
	if err := second.Sync(context.Background(), snap, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	items := en.drain()
	records, states := ofKind(items, queue.KindRecord), ofKind(items, queue.KindState)
	if len(records) != 1 || len(states) != 1 {
		t.Fatalf("records = %+v, states = %+v", records, states)
	}
	if got := records[0].Attrs; len(got) != 1 || got[catalog.AttrName] != "Kitchen Air" {
		t.Errorf("only the changed attribute goes out: %v", got)
	}
	if len(records[0].Refs) != 0 {
		t.Errorf("a record that exists keeps its references: %+v", records[0].Refs)
	}
	if states[0].Attrs[catalog.AttrState] != "off" || !states[0].At.Equal(t0.Add(30*time.Minute)) {
		t.Errorf("state update = %+v", states[0])
	}
}

func TestEngine_OnOffChangeIsMetricOnEveryChange(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, "binary_sensor.garage_motion") // starts as off
	c1, c2, c3 := t0.Add(1*time.Second), t0.Add(1*time.Second+300*time.Millisecond), t0.Add(1*time.Second+800*time.Millisecond)
	en.emit(&snap, "binary_sensor.garage_motion", "on", c1, c1)
	en.emit(&snap, "binary_sensor.garage_motion", "off", c2, c2)
	en.emit(&snap, "binary_sensor.garage_motion", "on", c3, c3)
	items := en.drain()
	if len(items) != 3 {
		t.Fatalf("items = %d, want 3", len(items))
	}
	wantValues, wantTimes := []string{"1", "0", "1"}, []time.Time{c1, c2, c3}
	for i, it := range items {
		if it.Kind != queue.KindMetric || it.Key != key || len(it.Metrics) != 1 {
			t.Fatalf("item %d = %+v", i, it)
		}
		if m := it.Metrics[0]; m.Slug != catalog.AttrValue || m.Value != wantValues[i] || !m.At.Equal(wantTimes[i]) {
			t.Errorf("point %d = %+v, want %s at %v", i, m, wantValues[i], wantTimes[i])
		}
	}
}

func TestEngine_OnOffAttributeChangeWritesNothing(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	// Home Assistant sends state_changed for an attribute change too. The state stays the same.
	en.emit(&snap, "binary_sensor.garage_motion", "off", t0, t0.Add(time.Second))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("items = %+v", items)
	}
}

func TestEngine_OnOffComesBackFromUnavailableWithAPoint(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, "switch.kitchen_pump") // on
	en.emit(&snap, "switch.kitchen_pump", "unavailable", t0.Add(time.Minute), t0.Add(time.Minute))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("unavailable must not write: %+v", items)
	}
	en.emit(&snap, "switch.kitchen_pump", "on", t0.Add(2*time.Minute), t0.Add(2*time.Minute))
	items := en.drain()
	if got := metricValues(items, key, catalog.AttrValue); !slices.Equal(got, []string{"1"}) {
		t.Errorf("points after the return = %v, want [1]", got)
	}
}

func TestEngine_NumericIsSampledNotPushedOnChange(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, "sensor.kitchen_temperature")
	for i, v := range []string{"21.6", "21.7", "21.8", "21.9", "22.0"} {
		at := t0.Add(time.Duration(i+1) * time.Second)
		en.emit(&snap, "sensor.kitchen_temperature", v, at, at)
	}
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("a numeric change pushed %d items, want 0", len(items))
	}

	sampleAt := t0.Add(5 * time.Minute)
	en.e.Sample(sampleAt)
	items := en.drain()
	var found int
	for _, it := range items {
		if it.Kind != queue.KindMetric {
			t.Fatalf("unexpected item %+v", it)
		}
		if it.Key == key {
			found++
			if len(it.Metrics) != 1 || it.Metrics[0].Value != "22" || it.Metrics[0].Slug != catalog.AttrValue || !it.Metrics[0].At.Equal(sampleAt) {
				t.Errorf("sample = %+v", it.Metrics)
			}
		}
	}
	if found != 1 {
		t.Errorf("samples of the kitchen temperature = %d, want 1", found)
	}
	// Numeric entities: 4 temperatures + humidity + the unavailable workshop sensor (skipped) = 5 samples, plus the climate sample.
	if len(items) != 6 {
		t.Errorf("samples = %d, want 6", len(items))
	}
}

func TestEngine_SampleSkipsUnavailableAndOddStates(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	air, floor, hum := "sensor.garage_temperature_air", "sensor.garage_temperature_floor", "sensor.kitchen_humidity"
	en.emit(&snap, air, "12,5", t0.Add(time.Second), t0.Add(time.Second))
	en.emit(&snap, floor, "NaN", t0.Add(time.Second), t0.Add(time.Second))
	en.emit(&snap, hum, "", t0.Add(time.Second), t0.Add(time.Second))
	en.emit(&snap, "sensor.kitchen_temperature", "unknown", t0.Add(time.Second), t0.Add(time.Second))
	en.emit(&snap, "sensor.living_room_temperature", "hot", t0.Add(time.Second), t0.Add(time.Second))
	en.e.Sample(t0.Add(5 * time.Minute))
	items := en.drain()
	skipped := []string{entityKey(t, snap, air), entityKey(t, snap, floor), entityKey(t, snap, hum),
		entityKey(t, snap, "sensor.kitchen_temperature"), entityKey(t, snap, "sensor.living_room_temperature"),
		entityKey(t, snap, "sensor.workshop_temperature")}
	for _, it := range items {
		if slices.Contains(skipped, it.Key) {
			t.Errorf("a point was made for an entity without a valid number: %+v", it)
		}
		for _, m := range it.Metrics {
			if strings.ContainsAny(m.Value, "NaInf,") || m.Value == "" {
				t.Errorf("bad value %q", m.Value)
			}
		}
	}
	// A good value after the odd one is sampled again.
	en.emit(&snap, air, "13.5", t0.Add(6*time.Minute), t0.Add(6*time.Minute))
	en.e.Sample(t0.Add(10 * time.Minute))
	if got := metricValues(en.drain(), entityKey(t, snap, air), catalog.AttrValue); !slices.Equal(got, []string{"13.5"}) {
		t.Errorf("values = %v", got)
	}
}

func TestEngine_ClimateModeIsStateAndTemperaturesAreSampled(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, "climate.kitchen_thermostat")

	// An attribute change with the same mode writes no state. The temperatures go to memory.
	for i := range snap.States {
		if snap.States[i].EntityID == "climate.kitchen_thermostat" {
			old := snap.States[i]
			snap.States[i].Attributes = map[string]any{"current_temperature": 19.5, "temperature": 23.0, "friendly_name": "Kitchen Thermostat"}
			en.e.Handle(changeEvent(old, snap.States[i]), t0.Add(time.Second))
		}
	}
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("items = %+v", items)
	}
	// A new mode is a state update with the change time.
	changed := t0.Add(2 * time.Minute)
	en.emit(&snap, "climate.kitchen_thermostat", "off", changed, changed)
	items := en.drain()
	if len(items) != 1 || items[0].Kind != queue.KindState || items[0].Attrs[catalog.AttrState] != "off" || !items[0].At.Equal(changed) {
		t.Fatalf("mode change items = %+v", items)
	}
	// The same mode again writes nothing.
	en.emit(&snap, "climate.kitchen_thermostat", "off", changed, changed)
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("items = %+v", items)
	}

	en.e.Sample(t0.Add(5 * time.Minute))
	items = en.drain()
	it := find(items, queue.KindMetric, catalog.TemplateEntity, key)
	if it == nil || len(it.Metrics) != 2 {
		t.Fatalf("climate sample = %+v", it)
	}
	got := map[string]string{}
	for _, m := range it.Metrics {
		got[m.Slug] = m.Value
	}
	if got[catalog.AttrValue] != "19.5" || got[catalog.AttrTargetValue] != "23" {
		t.Errorf("climate points = %v", got)
	}
}

func TestEngine_UnavailableIsDebounced(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, "sensor.kitchen_temperature")
	avail := func(items []queue.Item) []queue.Item {
		var out []queue.Item
		for _, it := range items {
			if it.Kind == queue.KindState && it.Key == key {
				out = append(out, it)
			}
		}
		return out
	}

	en.emit(&snap, "sensor.kitchen_temperature", "unavailable", t0, t0)
	en.e.CheckUnavailable(t0.Add(4 * time.Minute))
	if got := avail(en.drain()); len(got) != 0 {
		t.Fatalf("before 5 minutes: %+v", got)
	}
	en.e.CheckUnavailable(t0.Add(5 * time.Minute))
	got := avail(en.drain())
	if len(got) != 1 || got[0].Bools[catalog.AttrAvailable] != false || !got[0].At.Equal(t0) {
		t.Fatalf("at 5 minutes: %+v", got)
	}
	if _, ok := got[0].Bools[catalog.AttrAvailable]; !ok {
		t.Fatal("the update must carry ha_available")
	}
	en.e.CheckUnavailable(t0.Add(30 * time.Minute))
	if got := avail(en.drain()); len(got) != 0 {
		t.Fatalf("a second mark: %+v", got)
	}

	back := t0.Add(time.Hour)
	en.emit(&snap, "sensor.kitchen_temperature", "21.5", back, back)
	got = avail(en.drain())
	if len(got) != 1 || !got[0].Bools[catalog.AttrAvailable] || !got[0].At.Equal(back) {
		t.Fatalf("after the return: %+v", got)
	}
}

func TestEngine_ShortGapWritesNothing(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	en.emit(&snap, "sensor.kitchen_temperature", "unavailable", t0, t0)
	en.e.CheckUnavailable(t0.Add(2 * time.Minute))
	en.emit(&snap, "sensor.kitchen_temperature", "21.5", t0.Add(3*time.Minute), t0.Add(3*time.Minute))
	en.e.CheckUnavailable(t0.Add(10 * time.Minute))
	key := entityKey(t, snap, "sensor.kitchen_temperature")
	for _, it := range en.drain() {
		if it.Kind == queue.KindState && it.Key == key {
			t.Fatalf("a gap shorter than 5 minutes must not write: %+v", it)
		}
	}
}

func TestEngine_AnEntityUnavailableAtSyncIsMarkedAfterTheDebounce(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t) // the workshop sensor is unavailable since 10:00
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, "sensor.workshop_temperature")
	en.e.CheckUnavailable(t0)
	items := en.drain()
	if len(items) != 1 || items[0].Key != key || items[0].Bools[catalog.AttrAvailable] {
		t.Fatalf("items = %+v", items)
	}
	if want := time.Date(2026, 12, 19, 10, 0, 0, 123456000, time.UTC); !items[0].At.Equal(want) {
		t.Errorf("At = %v, want the time it became unavailable: %v", items[0].At, want)
	}
}

func TestEngine_RestartKeepsTheUnavailableMark(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.e.CheckUnavailable(t0)
	en.publishAll()

	second := en.newEngine(selection.Rules{})
	if err := second.Sync(context.Background(), snap, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	second.CheckUnavailable(t0.Add(time.Hour))
	if items := en.drain(); len(ofKind(items, queue.KindState)) != 0 {
		t.Fatalf("a restart repeated the mark: %+v", items)
	}
}

func TestEngine_ARestartMarksAnEntityThatCameBack(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.e.CheckUnavailable(t0) // the workshop sensor is marked unavailable
	en.publishAll()

	back := t0.Add(10 * time.Minute)
	setState(&snap, "sensor.workshop_temperature", "15.5", back)
	second := en.newEngine(selection.Rules{})
	if err := second.Sync(context.Background(), snap, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	items := ofKind(en.drain(), queue.KindState)
	if len(items) != 1 || !items[0].Bools[catalog.AttrAvailable] || !items[0].At.Equal(back) {
		t.Fatalf("items = %+v", items)
	}
}

func TestEngine_HeartbeatQueueMetricsOnlyWhenNonZero(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	en.sync(snapshot(t), t0)
	en.drain()

	en.e.Heartbeat(t0.Add(10*time.Minute), 0, 0, "")
	items := en.drain()
	if len(items) != 1 || items[0].Kind != queue.KindState || items[0].Template != catalog.TemplateSite || items[0].Key != siteID {
		t.Fatalf("a healthy heartbeat = %+v", items)
	}
	if items[0].Attrs[catalog.AttrLastSeenAt] != "2026-12-19T12:10:00Z" || !items[0].At.Equal(t0.Add(10*time.Minute)) {
		t.Errorf("last seen = %+v", items[0])
	}

	en.e.Heartbeat(t0.Add(20*time.Minute), 7, 0, "")
	items = en.drain()
	metrics := ofKind(items, queue.KindMetric)
	if len(items) != 2 || len(metrics) != 1 {
		t.Fatalf("heartbeat with a queue = %+v", items)
	}
	got := map[string]string{}
	for _, m := range metrics[0].Metrics {
		got[m.Slug] = m.Value
	}
	if got[catalog.AttrQueueDepth] != "7" || got[catalog.AttrDroppedPoints] != "0" || metrics[0].Key != siteID || metrics[0].Template != catalog.TemplateSite {
		t.Errorf("points = %v", metrics[0])
	}

	// The queue is empty again: one more point that tells it, then none.
	en.e.Heartbeat(t0.Add(30*time.Minute), 0, 0, "")
	items = en.drain()
	if m := ofKind(items, queue.KindMetric); len(m) != 1 {
		t.Fatalf("the point that tells zero = %+v", items)
	} else if got := metricValues(m, siteID, catalog.AttrQueueDepth); !slices.Equal(got, []string{"0"}) {
		t.Errorf("queue depth = %v", got)
	}
	en.e.Heartbeat(t0.Add(40*time.Minute), 0, 0, "")
	if m := ofKind(en.drain(), queue.KindMetric); len(m) != 0 {
		t.Fatalf("zero twice must write no metric: %+v", m)
	}

	en.e.Heartbeat(t0.Add(50*time.Minute), 0, 3, "")
	if got := metricValues(en.drain(), siteID, catalog.AttrDroppedPoints); !slices.Equal(got, []string{"3"}) {
		t.Errorf("dropped points = %v", got)
	}
}

func TestEngine_HeartbeatWritesTheLastErrorWhenItChanges(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	en.sync(snapshot(t), t0)
	en.drain()
	errs := func(items []queue.Item) []string {
		var out []string
		for _, it := range items {
			if v, ok := it.Attrs[catalog.AttrLastError]; ok {
				out = append(out, v)
			}
		}
		return out
	}
	en.e.Heartbeat(t0.Add(time.Minute), 0, 0, "")
	if got := errs(en.drain()); len(got) != 0 {
		t.Fatalf("no error: %v", got)
	}
	en.e.Heartbeat(t0.Add(2*time.Minute), 0, 0, "HTTP 503")
	if got := errs(en.drain()); !slices.Equal(got, []string{"HTTP 503"}) {
		t.Fatalf("new error: %v", got)
	}
	en.e.Heartbeat(t0.Add(3*time.Minute), 0, 0, "HTTP 503")
	if got := errs(en.drain()); len(got) != 0 {
		t.Fatalf("the same error: %v", got)
	}
	en.e.Heartbeat(t0.Add(4*time.Minute), 0, 0, "")
	if got := errs(en.drain()); !slices.Equal(got, []string{""}) {
		t.Fatalf("the error is gone: %v", got)
	}
}

func TestEngine_EntityRenameKeepsKey(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, "sensor.kitchen_temperature")

	for i := range snap.Entities {
		if snap.Entities[i].EntityID == "sensor.kitchen_temperature" {
			snap.Entities[i].EntityID = "sensor.kitchen_air_temperature"
		}
	}
	for i := range snap.States {
		if snap.States[i].EntityID == "sensor.kitchen_temperature" {
			snap.States[i].EntityID = "sensor.kitchen_air_temperature"
		}
	}
	en.sync(snap, t0.Add(time.Minute))
	items := en.drain()
	records := ofKind(items, queue.KindRecord)
	if len(records) != 1 || records[0].Key != key {
		t.Fatalf("records = %+v, want one record with key %s", records, key)
	}
	if got := records[0].Attrs; len(got) != 1 || got[catalog.AttrEntityID] != "sensor.kitchen_air_temperature" {
		t.Errorf("attrs = %v", got)
	}
	// The renamed entity keeps its memory and its key for samples.
	en.e.Sample(t0.Add(5 * time.Minute))
	if got := metricValues(en.drain(), key, catalog.AttrValue); len(got) != 1 {
		t.Errorf("samples under the old key = %v", got)
	}
}

func TestEngine_RegistryChangesUpdateOnlyTheChangedAttributes(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	// A device moves to another area, and loses its model.
	for i := range snap.Devices {
		if snap.Devices[i].ID == "dev_climate_node" {
			snap.Devices[i].AreaID = "kitchen"
			snap.Devices[i].Model = ""
		}
	}
	en.sync(snap, t0.Add(time.Minute))
	records := ofKind(en.drain(), queue.KindRecord)
	dev := find(records, queue.KindRecord, catalog.TemplateDevice, siteID+":dev_climate_node")
	if dev == nil || dev.Attrs[catalog.AttrArea] != "Kitchen" {
		t.Fatalf("device record = %+v", dev)
	}
	if v, ok := dev.Attrs[catalog.AttrModel]; !ok || v != "" {
		t.Errorf("a value that is gone must be sent as an empty text: %+v", dev.Attrs)
	}
	if _, ok := dev.Attrs[catalog.AttrName]; ok {
		t.Errorf("unchanged attributes must not go out: %+v", dev.Attrs)
	}
	// The entities of that device get the new area through their own records.
	var areaChanged int
	for _, r := range records {
		if r.Template == catalog.TemplateEntity && r.Attrs[catalog.AttrArea] == "Kitchen" {
			areaChanged++
		}
	}
	if areaChanged != 3 { // the garage air, garage floor and garage node connectivity entities
		t.Errorf("entity records with a new area = %d, want 3", areaChanged)
	}
}

func TestEngine_DeviceChangeSendsTheDeviceReferenceAgain(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	for i := range snap.Entities {
		if snap.Entities[i].EntityID == "sensor.kitchen_temperature" {
			snap.Entities[i].DeviceID = "dev_thermostat"
		}
	}
	en.sync(snap, t0.Add(time.Minute))
	records := ofKind(en.drain(), queue.KindRecord)
	rec := find(records, queue.KindRecord, catalog.TemplateEntity, entityKey(t, snap, "sensor.kitchen_temperature"))
	if rec == nil {
		t.Fatalf("records = %+v", records)
	}
	if got := rec.Refs[catalog.AttrDeviceRef]; got.Key != siteID+":dev_thermostat" {
		t.Errorf("references = %+v", rec.Refs)
	}
	if _, ok := rec.Refs[catalog.AttrSiteRef]; ok {
		t.Errorf("the site did not change: %+v", rec.Refs)
	}
}

func TestEngine_NewlySelectedEntityGetsItsRecordFirst(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	// A sensor without state_class starts with a text state. It is not selected.
	snap.Entities = append(snap.Entities, hass.EntityEntry{ID: "regnew", EntityID: "sensor.late_number", DeviceID: "dev_kitchen_sensor"})
	snap.States = append(snap.States, hass.State{EntityID: "sensor.late_number", State: "unknown", Attributes: map[string]any{"friendly_name": "Late Number"}, LastChanged: t0, LastUpdated: t0})
	en.sync(snap, t0)
	if items := en.drain(); find(items, queue.KindRecord, catalog.TemplateEntity, siteID+":regnew") != nil {
		t.Fatal("the sensor must not be selected at the start")
	}
	en.emit(&snap, "sensor.late_number", "42.5", t0.Add(time.Minute), t0.Add(time.Minute))
	items := en.drain()
	rec := find(items, queue.KindRecord, catalog.TemplateEntity, siteID+":regnew")
	if rec == nil || rec.Attrs[catalog.AttrName] != "Late Number" {
		t.Fatalf("items = %+v", items)
	}
	if rec.Refs[catalog.AttrDeviceRef].Key != siteID+":dev_kitchen_sensor" {
		t.Errorf("references = %+v", rec.Refs)
	}
	// It is sampled from now on.
	en.e.Sample(t0.Add(5 * time.Minute))
	if got := metricValues(en.drain(), siteID+":regnew", catalog.AttrValue); !slices.Equal(got, []string{"42.5"}) {
		t.Errorf("samples = %v", got)
	}
}

func TestEngine_UnknownEntityWaitsForTheNextSync(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	st := hass.State{EntityID: "sensor.brand_new", State: "5", Attributes: map[string]any{"state_class": "measurement"}, LastChanged: t0, LastUpdated: t0}
	en.e.Handle(hass.Event{Type: hass.EventStateChanged, State: &hass.StateChange{EntityID: st.EntityID, New: &st}}, t0)
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("an entity that the last sync did not know must wait for the registry: %+v", items)
	}
	snap.Entities = append(snap.Entities, hass.EntityEntry{ID: "regbrand", EntityID: "sensor.brand_new"})
	snap.States = append(snap.States, st)
	en.sync(snap, t0.Add(time.Minute))
	if find(en.drain(), queue.KindRecord, catalog.TemplateEntity, siteID+":regbrand") == nil {
		t.Fatal("the next sync must create the record")
	}
}

func TestEngine_IgnoresEventsThatAreNotStateChanges(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	en.e.Handle(hass.Event{Type: hass.EventRegistryUpdated}, t0)
	en.e.Handle(hass.Event{Type: hass.EventReconnected}, t0)
	en.e.Handle(hass.Event{Type: hass.EventStateChanged}, t0)
	en.e.Handle(hass.Event{Type: hass.EventStateChanged, State: &hass.StateChange{EntityID: "sensor.kitchen_temperature"}}, t0)
	// An entity that is not selected.
	st := hass.State{EntityID: "person.resident_one", State: "away", LastChanged: t0}
	en.e.Handle(hass.Event{Type: hass.EventStateChanged, State: &hass.StateChange{EntityID: st.EntityID, New: &st}}, t0)
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("items = %+v", items)
	}
}

func TestEngine_OnOffChangedWhileDisconnectedGetsAPointAtTheNextSync(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	changed := t0.Add(90 * time.Second)
	setState(&snap, "switch.kitchen_heater", "on", changed) // was off
	en.sync(snap, t0.Add(2*time.Minute))
	items := en.drain()
	key := entityKey(t, snap, "switch.kitchen_heater")
	var pts []queue.Metric
	for _, it := range items {
		if it.Kind == queue.KindMetric && it.Key == key {
			pts = append(pts, it.Metrics...)
		}
	}
	if len(pts) != 1 || pts[0].Value != "1" || !pts[0].At.Equal(changed) {
		t.Fatalf("points = %+v, want 1 at the change time", pts)
	}
	if n := len(ofKind(items, queue.KindMetric)); n != 1 {
		t.Errorf("only the changed entity gets a point: %d metric items", n)
	}
}

func TestEngine_ResendOnOff(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	en.emit(&snap, "switch.kitchen_pump", "unavailable", t0.Add(time.Minute), t0.Add(time.Minute))
	en.drain()
	at := t0.Add(time.Hour)
	en.e.ResendOnOff(at)
	items := en.drain()
	// 2 motion sensors, connectivity, heater, pump (unavailable: skipped).
	if len(items) != 4 {
		t.Fatalf("items = %d, want 4", len(items))
	}
	want := map[string]string{
		entityKey(t, snap, "binary_sensor.garage_motion"):            "0",
		entityKey(t, snap, "binary_sensor.hall_motion"):              "1",
		entityKey(t, snap, "binary_sensor.garage_node_connectivity"): "1",
		entityKey(t, snap, "switch.kitchen_heater"):                  "0",
	}
	for _, it := range items {
		v, ok := want[it.Key]
		if !ok || it.Kind != queue.KindMetric || len(it.Metrics) != 1 || it.Metrics[0].Value != v || !it.Metrics[0].At.Equal(at) {
			t.Errorf("item = %+v", it)
		}
	}
}

func TestEngine_NeverSendsLocationData(t *testing.T) {
	en := newEnv(t, selection.Rules{Include: []string{"*"}})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.e.Sample(t0.Add(time.Minute))
	en.e.ResendOnOff(t0.Add(time.Minute))
	items := en.drain()
	if len(items) == 0 {
		t.Fatal("no items")
	}
	for _, it := range items {
		var text []string
		text = append(text, it.Key, it.Template, it.Label)
		for k, v := range it.Attrs {
			text = append(text, k, v)
		}
		for _, m := range it.Metrics {
			text = append(text, m.Slug, m.Value)
		}
		joined := strings.ToLower(strings.Join(text, " "))
		for _, bad := range []string{"latitude", "longitude", "gps", "person.", "device_tracker.", "resident_one", "phone_one"} {
			if strings.Contains(joined, bad) {
				t.Errorf("item %+v contains %q", it, bad)
			}
		}
	}
}

// failingReader answers every read with an error.
type failingReader struct {
	err   error
	mu    sync.Mutex
	calls int
}

func (f *failingReader) EntityByKey(context.Context, string, string) (string, bool, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return "", false, f.err
}

func (f *failingReader) EntityValues(context.Context, string, ...string) (map[string]string, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return nil, f.err
}

func (f *failingReader) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// countingReader counts the reads that the engine makes.
type countingReader struct {
	inner engine.Reader
	mu    sync.Mutex
	calls int
}

func (c *countingReader) EntityByKey(ctx context.Context, template, key string) (string, bool, error) {
	c.mu.Lock()
	c.calls++
	c.mu.Unlock()
	return c.inner.EntityByKey(ctx, template, key)
}

func (c *countingReader) EntityValues(ctx context.Context, id string, slugs ...string) (map[string]string, error) {
	c.mu.Lock()
	c.calls++
	c.mu.Unlock()
	return c.inner.EntityValues(ctx, id, slugs...)
}

func (c *countingReader) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

var errNetwork = errors.New("dial tcp: connection refused")

func (en *env) engineWith(reader engine.Reader, mem queue.Memory) *engine.Engine {
	return engine.New(engine.Options{
		SiteID: siteID, AddonVersion: "0.1.0", Queue: en.q, IDs: en.ids, Reader: reader, Memory: mem, Log: quiet(),
	})
}

// A refused token is not an outage: the sync stops with the error and queues nothing.
func TestEngine_SyncReturnsAPermanentErrorOfTheReaderAndPushesNothing(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	denied := &omni.APIError{Status: 401, Title: "Unauthorized"}
	e := en.engineWith(&failingReader{err: denied}, nil)
	err := e.Sync(context.Background(), snapshot(t), t0)
	var api *omni.APIError
	if !errors.As(err, &api) || api.Status != 401 {
		t.Fatalf("error = %v, want the 401", err)
	}
	if en.q.Len() != 0 {
		t.Fatalf("the queue holds %d items", en.q.Len())
	}
}

func TestEngine_SyncStopsWhenTheContextEnds(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	e := en.engineWith(&failingReader{err: context.Canceled}, nil)
	if err := e.Sync(ctx, snapshot(t), t0); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if en.q.Len() != 0 {
		t.Fatalf("the queue holds %d items", en.q.Len())
	}
}

// Omnismith is down at the start. The engine still queues everything: the records, the states and the points.
func TestEngine_StartsWithoutReadsWhenOmnismithIsDown(t *testing.T) {
	for name, down := range map[string]error{
		"network":      errNetwork,
		"server error": &omni.APIError{Status: 503},
		"rate limit":   &omni.APIError{Status: 429},
	} {
		t.Run(name, func(t *testing.T) {
			en := newEnv(t, selection.Rules{})
			e := en.engineWith(&failingReader{err: down}, nil)
			snap := snapshot(t)
			if err := e.Sync(context.Background(), snap, t0); err != nil {
				t.Fatalf("a temporary error must not stop the sync: %v", err)
			}
			items := en.drain()
			if got := len(ofKind(items, queue.KindRecord)); got != 19 {
				t.Fatalf("records = %d, want 19: a record that cannot be checked is queued as new", got)
			}
			kitchen := find(items, queue.KindRecord, catalog.TemplateEntity, entityKey(t, snap, "sensor.kitchen_temperature"))
			if kitchen == nil || kitchen.Attrs[catalog.AttrName] != "Kitchen Temperature" || kitchen.Refs[catalog.AttrSiteRef].Key != siteID || !kitchen.Bools[catalog.AttrAvailable] {
				t.Errorf("kitchen record = %+v", kitchen)
			}
			if find(items, queue.KindState, catalog.TemplateEntity, entityKey(t, snap, "climate.kitchen_thermostat")) == nil {
				t.Error("the state of the thermostat is missing")
			}
			if got := metricValues(items, entityKey(t, snap, "switch.kitchen_pump"), catalog.AttrValue); !slices.Equal(got, []string{"1"}) {
				t.Errorf("first point of the pump = %v", got)
			}
			if e.Unchecked() != 19 || e.SelectedCount() != 13 {
				t.Errorf("Unchecked = %d, SelectedCount = %d", e.Unchecked(), e.SelectedCount())
			}
			// Events, samples and the unavailable check work.
			en.emitTo(e, &snap, "binary_sensor.garage_motion", "on", t0.Add(time.Second), t0.Add(time.Second))
			e.Sample(t0.Add(time.Minute))
			e.CheckUnavailable(t0)
			got := en.drain()
			if len(ofKind(got, queue.KindMetric)) != 1+6 || len(ofKind(got, queue.KindState)) != 1 {
				t.Errorf("items after the start = %d metrics, %d states", len(ofKind(got, queue.KindMetric)), len(ofKind(got, queue.KindState)))
			}
		})
	}
}

// switchReader reads through inner. It fails while err is set.
type switchReader struct {
	inner engine.Reader
	mu    sync.Mutex
	err   error
}

func (r *switchReader) setErr(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err = err
}

func (r *switchReader) failure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *switchReader) EntityByKey(ctx context.Context, template, key string) (string, bool, error) {
	if err := r.failure(); err != nil {
		return "", false, err
	}
	return r.inner.EntityByKey(ctx, template, key)
}

func (r *switchReader) EntityValues(ctx context.Context, id string, slugs ...string) (map[string]string, error) {
	if err := r.failure(); err != nil {
		return nil, err
	}
	return r.inner.EntityValues(ctx, id, slugs...)
}

// After the records are written, the next sync reads them again and finds nothing to change.
func TestEngine_RechecksTheRecordsThatItCouldNotRead(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	reader := &switchReader{inner: en.c, err: errNetwork}
	e := en.engineWith(reader, nil)
	if err := e.Sync(context.Background(), snap, t0); err != nil {
		t.Fatal(err)
	}
	if e.Unchecked() != 19 {
		t.Fatalf("Unchecked = %d, want 19", e.Unchecked())
	}
	en.publishAll() // the records are in Omnismith now

	reader.setErr(nil)
	if err := e.Sync(context.Background(), snap, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if e.Unchecked() != 0 {
		t.Fatalf("Unchecked after the recheck = %d, want 0", e.Unchecked())
	}
	items := en.drain()
	if len(ofKind(items, queue.KindRecord)) != 0 || len(ofKind(items, queue.KindState)) != 0 {
		t.Fatalf("the recheck wrote: %+v", items)
	}
}

// When Omnismith answers but the records are not there yet, the engine does not queue them a second time.
func TestEngine_ARecordThatIsNotThereYetStaysUncheckedAndIsNotQueuedAgain(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	reader := &switchReader{inner: en.c, err: errNetwork}
	e := en.engineWith(reader, nil)
	if err := e.Sync(context.Background(), snap, t0); err != nil {
		t.Fatal(err)
	}
	if got := len(ofKind(en.drain(), queue.KindRecord)); got != 19 {
		t.Fatalf("records = %d", got)
	}
	reader.setErr(nil) // the items are not sent yet, so Omnismith has no record
	if err := e.Sync(context.Background(), snap, t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := len(ofKind(en.drain(), queue.KindRecord)); got != 0 {
		t.Fatalf("a second sync queued %d records", got)
	}
	if e.Unchecked() != 19 {
		t.Fatalf("Unchecked = %d, want 19: the records are still not checked", e.Unchecked())
	}
}

// A restart reads what the engine stored. It needs no read of Omnismith, so it works while Omnismith is down.
func TestEngine_MemorySurvivesARestartAndNeedsNoRead(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	first := en.engineWith(en.c, en.q)
	if err := first.Sync(context.Background(), snap, t0); err != nil {
		t.Fatal(err)
	}
	en.publishAll()

	// A new process. Omnismith is down.
	down := &failingReader{err: errNetwork}
	second := en.engineWith(down, en.q)
	if err := second.Sync(context.Background(), snap, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if down.count() != 0 {
		t.Errorf("the restart made %d reads: it must use its memory", down.count())
	}
	if second.Unchecked() != 0 {
		t.Errorf("Unchecked = %d", second.Unchecked())
	}
	items := en.drain()
	if got := len(ofKind(items, queue.KindRecord)); got != 0 {
		t.Errorf("a restart wrote %d records, want 0", got)
	}
	if got := len(ofKind(items, queue.KindState)); got != 0 {
		t.Errorf("a restart wrote %d state updates, want 0", got)
	}
	// The engine works at once.
	en.emitTo(second, &snap, "binary_sensor.garage_motion", "on", t0.Add(time.Hour+time.Second), t0.Add(time.Hour+time.Second))
	second.Sample(t0.Add(time.Hour + time.Minute))
	got := en.drain()
	if got := metricValues(got, entityKey(t, snap, "binary_sensor.garage_motion"), catalog.AttrValue); !slices.Equal(got, []string{"1"}) {
		t.Errorf("points of the motion sensor = %v", got)
	}
	if got := metricValues(en.drain(), "", ""); len(got) != 0 {
		t.Errorf("points = %v", got)
	}
	if down.count() != 0 {
		t.Errorf("reads = %d", down.count())
	}
}

// A change that the engine made is in its memory too, so a restart does not write it again.
func TestEngine_MemoryHoldsTheChangesOfTheLastRun(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	first := en.engineWith(en.c, en.q)
	if err := first.Sync(context.Background(), snap, t0); err != nil {
		t.Fatal(err)
	}
	en.publishAll()
	// The user renames a device. The engine writes the new name and the mode change.
	for i := range snap.Devices {
		if snap.Devices[i].ID == "dev_garage_motion" {
			snap.Devices[i].NameByUser = "Garage Door Motion"
		}
	}
	setState(&snap, "climate.kitchen_thermostat", "off", t0.Add(time.Minute))
	if err := first.Sync(context.Background(), snap, t0.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if items := en.drain(); len(ofKind(items, queue.KindRecord)) != 1 || len(ofKind(items, queue.KindState)) != 1 {
		t.Fatalf("items = %+v", items)
	}
	// Both items are in the queue file but not in Omnismith. A restart while Omnismith is down must not queue them again.
	second := en.engineWith(&failingReader{err: errNetwork}, en.q)
	if err := second.Sync(context.Background(), snap, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	items := en.drain()
	if len(ofKind(items, queue.KindRecord)) != 0 || len(ofKind(items, queue.KindState)) != 0 {
		t.Fatalf("the restart wrote again: %+v", items)
	}
}

func TestEngine_AnEntityThatBecomesSelectedIsQueuedWithoutAnyRead(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	snap.Entities = append(snap.Entities, hass.EntityEntry{ID: "regnew", EntityID: "sensor.late_number", DeviceID: "dev_kitchen_sensor"})
	snap.States = append(snap.States, hass.State{EntityID: "sensor.late_number", State: "unknown", Attributes: map[string]any{"friendly_name": "Late Number"}, LastChanged: t0, LastUpdated: t0})
	reader := &countingReader{inner: en.c}
	e := en.engineWith(reader, nil)
	if err := e.Sync(context.Background(), snap, t0); err != nil {
		t.Fatal(err)
	}
	en.drain()
	reads := reader.count()
	st := hass.State{EntityID: "sensor.late_number", State: "42.5", Attributes: map[string]any{"friendly_name": "Late Number"}, LastChanged: t0.Add(time.Minute)}
	e.Handle(hass.Event{Type: hass.EventStateChanged, State: &hass.StateChange{EntityID: st.EntityID, New: &st}}, t0.Add(time.Minute))
	if reader.count() != reads {
		t.Errorf("Handle made %d reads: it must not wait for Omnismith", reader.count()-reads)
	}
	items := en.drain()
	rec := find(items, queue.KindRecord, catalog.TemplateEntity, siteID+":regnew")
	if rec == nil || rec.Refs[catalog.AttrDeviceRef].Key != siteID+":dev_kitchen_sensor" {
		t.Fatalf("items = %+v", items)
	}
	if e.Unchecked() == 0 {
		t.Error("the new record is not checked yet")
	}
}

func TestEngine_HeartbeatWritesTheLastErrorInItsOwnItem(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	en.sync(snapshot(t), t0)
	en.drain()
	en.e.Heartbeat(t0.Add(time.Minute), 0, 0, "HTTP 503")
	items := en.drain()
	if len(items) != 2 {
		t.Fatalf("items = %+v", items)
	}
	var seen, errText int
	for _, it := range items {
		_, hasSeen := it.Attrs[catalog.AttrLastSeenAt]
		_, hasErr := it.Attrs[catalog.AttrLastError]
		if hasSeen && hasErr {
			t.Errorf("the heartbeat and the error share an item: %+v", it)
		}
		if hasSeen {
			seen++
		}
		if hasErr {
			errText++
		}
	}
	if seen != 1 || errText != 1 {
		t.Errorf("items with the time = %d, with the error = %d", seen, errText)
	}
}

func TestEngine_EstimatePointsPerMonth(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	en.sync(snapshot(t), t0)
	// Numeric series: 4 temperatures, humidity and the workshop sensor = 6, and the climate entity has 2.
	// On/off entities: 2 motion sensors, connectivity, 2 switches = 5.
	const month = 30 * 24 * time.Hour
	want := 8*int(month/(5*time.Minute)) + 5*720 + 4320
	if got := en.e.EstimatePointsPerMonth(5 * time.Minute); got != want {
		t.Errorf("estimate = %d, want %d", got, want)
	}
	if got := en.e.EstimatePointsPerMonth(time.Hour); got != 8*720+5*720+4320 {
		t.Errorf("estimate per hour = %d", got)
	}
}
