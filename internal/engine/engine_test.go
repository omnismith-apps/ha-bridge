package engine_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"strconv"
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

// defaultGap is the minimum point gap of the engine that newEnv makes.
const defaultGap = 10 * time.Second

type env struct {
	t   *testing.T
	srv *omnitest.Server
	c   *omni.Client
	q   *queue.Queue
	ids publish.IDs
	e   *engine.Engine
	gap time.Duration
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newEnv(t *testing.T, rules selection.Rules) *env { return newEnvWith(t, rules, defaultGap) }

// newEnvWith makes an env whose engines use a minimum point gap.
func newEnvWith(t *testing.T, rules selection.Rules, gap time.Duration) *env {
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
	en := &env{t: t, srv: srv, c: c, q: q, ids: publish.NewIDs(), gap: gap}
	en.e = en.newEngine(rules)
	return en
}

// newEngine makes an engine with empty memory on the same queue and project.
func (en *env) newEngine(rules selection.Rules) *engine.Engine {
	return engine.New(engine.Options{
		SiteID: siteID, AddonVersion: "0.1.0", Rules: rules, MinPointGap: en.gap,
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

// points returns the value points of one entity, in the order of the queue.
func points(items []queue.Item, key string) []queue.Metric {
	var out []queue.Metric
	for _, it := range items {
		if it.Kind != queue.KindMetric || it.Key != key {
			continue
		}
		for _, m := range it.Metrics {
			if m.Slug == catalog.AttrValue {
				out = append(out, m)
			}
		}
	}
	return out
}

// wantPoints checks the values and the times of the points of one entity.
func wantPoints(t *testing.T, got []queue.Metric, values []string, times []time.Time) {
	t.Helper()
	if len(got) != len(values) || len(times) != len(values) {
		t.Fatalf("points = %+v, want values %v at %v", got, values, times)
	}
	for i, m := range got {
		value, at := values[i], times[i] //nolint:gosec // the guard above checks the lengths
		if m.Value != value || !m.At.Equal(at) {
			t.Errorf("point %d = %s at %v, want %s at %v", i, m.Value, m.At, value, at)
		}
	}
}

// emitAttributeChange sends a state change that keeps the state and the change time and sets one new attribute.
func (en *env) emitAttributeChange(snap *hass.Snapshot, entityID string, now time.Time) {
	en.t.Helper()
	for i := range snap.States {
		if snap.States[i].EntityID != entityID {
			continue
		}
		old := snap.States[i]
		next := old
		next.Attributes = map[string]any{"friendly_name": "New name"}
		snap.States[i] = next
		en.e.Handle(changeEvent(old, next), now)
		return
	}
	en.t.Fatalf("no state for %s", entityID)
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

const kitchenTemp = "sensor.kitchen_temperature"

func TestEngine_SyncWritesTheCurrentNumericValue(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	items := en.drain()
	key := entityKey(t, snap, kitchenTemp)
	var kitchenItems int
	for _, it := range items {
		if it.Kind == queue.KindMetric && it.Key == key {
			kitchenItems++
			if len(it.Metrics) != 1 {
				t.Errorf("the kitchenTemp item has %d points, want 1", len(it.Metrics))
			}
		}
	}
	if kitchenItems != 1 {
		t.Fatalf("metric items of the kitchenTemp temperature = %d, want 1", kitchenItems)
	}
	// The point has the time of the sync, not the time of the last change in the snapshot.
	wantPoints(t, points(items, key), []string{"21.5"}, []time.Time{t0})
	// Each numeric entity with a value gets its first point: 4 temperatures and the humidity.
	for _, id := range []string{"sensor.garage_temperature_air", "sensor.garage_temperature_floor", "sensor.living_room_temperature", "sensor.kitchen_humidity"} {
		if got := points(items, entityKey(t, snap, id)); len(got) != 1 || !got[0].At.Equal(t0) {
			t.Errorf("first point of %s = %+v", id, got)
		}
	}
	if got := points(items, entityKey(t, snap, "sensor.workshop_temperature")); len(got) != 0 {
		t.Errorf("an unavailable entity got a point: %+v", got)
	}

	// The same snapshot again changes no value: no numeric point.
	en.sync(snap, t0.Add(time.Minute))
	if items := en.drain(); len(ofKind(items, queue.KindMetric)) != 0 {
		t.Errorf("a second sync of the same values queued points: %+v", items)
	}
}

func TestEngine_NumericChangeIsAPointAtItsChangeTime(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	at := t0.Add(20 * time.Second)
	en.emit(&snap, kitchenTemp, "21.6", at, at.Add(300*time.Millisecond))
	items := en.drain()
	if len(items) != 1 || items[0].Kind != queue.KindMetric || items[0].Key != key || len(items[0].Metrics) != 1 {
		t.Fatalf("items = %+v, want one metric item", items)
	}
	if m := items[0].Metrics[0]; m.Slug != catalog.AttrValue || m.Value != "21.6" || !m.At.Equal(at) {
		t.Errorf("point = %+v, want ha_value 21.6 at %v", m, at)
	}
}

func TestEngine_NumericChangesInsideTheGapKeepTheLast(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	en.emit(&snap, kitchenTemp, "21.6", t0.Add(20*time.Second), t0.Add(20*time.Second))
	wantPoints(t, points(en.drain(), key), []string{"21.6"}, []time.Time{t0.Add(20 * time.Second)})

	en.emit(&snap, kitchenTemp, "21.7", t0.Add(22*time.Second), t0.Add(22*time.Second))
	en.emit(&snap, kitchenTemp, "21.8", t0.Add(25*time.Second), t0.Add(25*time.Second))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("changes inside the gap queued %+v", items)
	}
	en.e.EmitHeld(t0.Add(26 * time.Second)) // the gap ends at +30s
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("a flush tick inside the gap queued %+v", items)
	}
	en.e.EmitHeld(t0.Add(31 * time.Second))
	wantPoints(t, points(en.drain(), key), []string{"21.8"}, []time.Time{t0.Add(25 * time.Second)})
	en.e.EmitHeld(t0.Add(60 * time.Second))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("a held value was queued twice: %+v", items)
	}
}

func TestEngine_NumericChangeAfterTheGapDropsTheHeldValue(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	en.emit(&snap, kitchenTemp, "21.6", t0.Add(20*time.Second), t0.Add(20*time.Second))
	en.emit(&snap, kitchenTemp, "21.7", t0.Add(22*time.Second), t0.Add(22*time.Second)) // held
	en.drain()
	en.emit(&snap, kitchenTemp, "21.9", t0.Add(35*time.Second), t0.Add(35*time.Second))
	wantPoints(t, points(en.drain(), key), []string{"21.9"}, []time.Time{t0.Add(35 * time.Second)})
	en.e.EmitHeld(t0.Add(2 * time.Minute))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("the dropped held value came back: %+v", items)
	}
}

func TestEngine_SameNumericValueWritesNoPoint(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	en.emit(&snap, kitchenTemp, "21.6", t0.Add(20*time.Second), t0.Add(20*time.Second))
	en.drain()

	// Home Assistant sends a state change for an attribute change too. The value stays the same.
	// Inside the gap and after the gap: no point.
	en.emitAttributeChange(&snap, kitchenTemp, t0.Add(25*time.Second))
	en.emitAttributeChange(&snap, kitchenTemp, t0.Add(40*time.Second))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("an attribute change queued %+v", items)
	}

	// A value that goes back to the last point inside the gap leaves no held point for the value in between.
	en.emit(&snap, kitchenTemp, "21.7", t0.Add(41*time.Second), t0.Add(41*time.Second)) // a point: the gap ended at +30s
	wantPoints(t, points(en.drain(), entityKey(t, snap, kitchenTemp)), []string{"21.7"}, []time.Time{t0.Add(41 * time.Second)})
	en.emit(&snap, kitchenTemp, "21.8", t0.Add(43*time.Second), t0.Add(43*time.Second)) // held
	en.emit(&snap, kitchenTemp, "21.7", t0.Add(45*time.Second), t0.Add(45*time.Second)) // back to the last point
	en.e.EmitHeld(t0.Add(time.Minute))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("a value that went back queued %+v", items)
	}
}

func TestEngine_SampleRepeatsOnlyValuesWithoutAPoint(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	en.emit(&snap, kitchenTemp, "21.6", t0.Add(20*time.Second), t0.Add(20*time.Second))
	en.drain()

	// The sync points and the change count as points: only the climate entity gets a sample.
	en.e.Sample(t0.Add(5 * time.Minute))
	items := en.drain()
	if len(items) != 1 || items[0].Key != entityKey(t, snap, "climate.kitchen_thermostat") {
		t.Fatalf("the first sample = %+v, want the climate item only", items)
	}

	// The sensors did not change since the last sample: 5 numeric entities with a value and the climate entity.
	sampleAt := t0.Add(10 * time.Minute)
	en.e.Sample(sampleAt)
	items = en.drain()
	if len(items) != 6 {
		t.Fatalf("the second sample = %d items, want 6: %+v", len(items), items)
	}
	for _, it := range items {
		if it.Kind != queue.KindMetric {
			t.Fatalf("unexpected item %+v", it)
		}
	}
	wantPoints(t, points(items, key), []string{"21.6"}, []time.Time{sampleAt})
}

func TestEngine_SampleSkipsAValueThatWaitsInTheGap(t *testing.T) {
	en := newEnvWith(t, selection.Rules{}, 10*time.Minute)
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	en.emit(&snap, kitchenTemp, "21.6", t0.Add(11*time.Minute), t0.Add(11*time.Minute)) // a point: the gap from the sync ended at +10m
	en.e.Sample(t0.Add(12 * time.Minute))
	en.drain()
	en.emit(&snap, kitchenTemp, "21.7", t0.Add(13*time.Minute), t0.Add(13*time.Minute)) // held until +21m

	// The value has a point to come. A repeat now would write the value twice and break the gap.
	en.e.Sample(t0.Add(17 * time.Minute))
	items := en.drain()
	if got := points(items, key); len(got) != 0 {
		t.Fatalf("the sample repeated a value that waits in the gap: %+v", got)
	}
	if len(items) != 5 { // the other 4 numeric entities and the climate entity
		t.Errorf("the sample = %d items, want 5", len(items))
	}
	en.e.EmitHeld(t0.Add(22 * time.Minute))
	wantPoints(t, points(en.drain(), key), []string{"21.7"}, []time.Time{t0.Add(13 * time.Minute)})
}

// The points of one numeric entity never go back in time. A point that would come before the previous
// point of the entity gets the time of the previous point plus 1 microsecond.
func TestEngine_NumericPointTimesNeverGoBack(t *testing.T) {
	const micro = time.Microsecond
	t.Run("a change after a keepalive", func(t *testing.T) {
		en := newEnv(t, selection.Rules{})
		snap := snapshot(t)
		en.sync(snap, t0)
		en.e.Sample(t0.Add(5 * time.Minute)) // the sync point counts: no repeat
		en.drain()
		key := entityKey(t, snap, kitchenTemp)
		sampleAt := t0.Add(10 * time.Minute)
		en.e.Sample(sampleAt)
		wantPoints(t, points(en.drain(), key), []string{"21.5"}, []time.Time{sampleAt})
		// The change has a time that is 5 seconds before the keepalive.
		en.emit(&snap, kitchenTemp, "21.9", sampleAt.Add(-5*time.Second), sampleAt.Add(time.Second))
		wantPoints(t, points(en.drain(), key), []string{"21.9"}, []time.Time{sampleAt.Add(micro)})
	})
	t.Run("a held value that is older than the last point", func(t *testing.T) {
		en := newEnv(t, selection.Rules{})
		snap := snapshot(t)
		en.sync(snap, t0)
		en.drain()
		key := entityKey(t, snap, kitchenTemp)
		en.emit(&snap, kitchenTemp, "21.6", t0.Add(30*time.Second), t0.Add(30*time.Second))
		en.drain()
		// An event with an older time arrives later. It is inside the gap, so the engine holds it.
		en.emit(&snap, kitchenTemp, "21.7", t0.Add(25*time.Second), t0.Add(31*time.Second))
		en.e.EmitHeld(t0.Add(45 * time.Second))
		wantPoints(t, points(en.drain(), key), []string{"21.7"}, []time.Time{t0.Add(30*time.Second + micro)})
	})
	t.Run("a value at sync that is older than the last point", func(t *testing.T) {
		en := newEnv(t, selection.Rules{})
		snap := snapshot(t)
		en.sync(snap, t0)
		en.drain()
		key := entityKey(t, snap, kitchenTemp)
		setState(&snap, kitchenTemp, "22.5", t0.Add(-time.Second))
		en.sync(snap, t0.Add(5*time.Second))
		wantPoints(t, points(en.drain(), key), []string{"22.5"}, []time.Time{t0.Add(micro)})
	})
}

func TestEngine_EmitAllHeldIgnoresTheGap(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	humidity := entityKey(t, snap, "sensor.kitchen_humidity")
	en.emit(&snap, kitchenTemp, "21.6", t0.Add(20*time.Second), t0.Add(20*time.Second))
	en.emit(&snap, kitchenTemp, "21.8", t0.Add(25*time.Second), t0.Add(25*time.Second)) // held until +30s
	en.emit(&snap, "sensor.kitchen_humidity", "50", t0.Add(26*time.Second), t0.Add(26*time.Second))
	en.drain()
	en.emit(&snap, "sensor.kitchen_humidity", "51", t0.Add(27*time.Second), t0.Add(27*time.Second)) // held
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("a change inside the gap queued %+v", items)
	}

	en.e.EmitAllHeld() // the gap of the kitchen temperature is not over
	items := en.drain()
	wantPoints(t, points(items, key), []string{"21.8"}, []time.Time{t0.Add(25 * time.Second)})
	wantPoints(t, points(items, humidity), []string{"51"}, []time.Time{t0.Add(27 * time.Second)})
	en.e.EmitAllHeld()
	en.e.EmitHeld(t0.Add(time.Minute))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("a held value was queued twice: %+v", items)
	}
}

// A state without a value must not drop a held change: the entity had this value before the break.
func TestEngine_AStateWithoutAValueQueuesTheHeldValue(t *testing.T) {
	for _, state := range []string{"unavailable", "unknown", "12,5"} {
		t.Run(state, func(t *testing.T) {
			en := newEnv(t, selection.Rules{})
			snap := snapshot(t)
			en.sync(snap, t0)
			en.drain()
			key := entityKey(t, snap, kitchenTemp)
			en.emit(&snap, kitchenTemp, "21.6", t0.Add(20*time.Second), t0.Add(20*time.Second))
			en.drain()
			en.emit(&snap, kitchenTemp, "21.8", t0.Add(25*time.Second), t0.Add(25*time.Second)) // held
			if got := points(en.drain(), key); len(got) != 0 {
				t.Fatalf("the change inside the gap queued %+v", got)
			}
			en.emit(&snap, kitchenTemp, state, t0.Add(27*time.Second), t0.Add(27*time.Second))
			wantPoints(t, points(en.drain(), key), []string{"21.8"}, []time.Time{t0.Add(25 * time.Second)})
			en.e.EmitHeld(t0.Add(time.Minute))
			if items := en.drain(); len(items) != 0 {
				t.Fatalf("the held value was queued twice: %+v", items)
			}
		})
	}
}

// Rule 1: at sync, a value that differs from the last point is a point, even inside the gap.
func TestEngine_SyncWritesAChangedValueInsideTheGap(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0) // the points of the sync have the time t0, and the gap ends at +10s
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	en.emit(&snap, kitchenTemp, "21.7", t0.Add(2*time.Second), t0.Add(2*time.Second)) // held
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("a change inside the gap queued %+v", items)
	}

	// The connection to Home Assistant came back. The value changed at +3s, inside the gap.
	setState(&snap, kitchenTemp, "22.5", t0.Add(3*time.Second))
	en.sync(snap, t0.Add(5*time.Second))
	wantPoints(t, points(en.drain(), key), []string{"22.5"}, []time.Time{t0.Add(3 * time.Second)})
	en.e.EmitHeld(t0.Add(time.Minute))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("the sync did not drop the held value: %+v", items)
	}

	// Another value, with a change time that is before the last point (+3s). The points of one entity keep
	// their order, so the point gets the time of the last point plus 1 microsecond and not its own time.
	setState(&snap, kitchenTemp, "23.5", t0.Add(time.Second))
	en.sync(snap, t0.Add(6*time.Second))
	wantPoints(t, points(en.drain(), key), []string{"23.5"}, []time.Time{t0.Add(3*time.Second + time.Microsecond)})
}

func TestEngine_NumericBackFromUnavailableIsAPoint(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	en.emit(&snap, kitchenTemp, "21.6", t0.Add(20*time.Second), t0.Add(20*time.Second))
	en.drain()
	en.emit(&snap, kitchenTemp, "unavailable", t0.Add(40*time.Second), t0.Add(40*time.Second))
	if got := points(en.drain(), key); len(got) != 0 {
		t.Fatalf("unavailable queued a point: %+v", got)
	}
	// The same value as before the break is a change: the entity had no value in between.
	en.emit(&snap, kitchenTemp, "21.6", t0.Add(50*time.Second), t0.Add(50*time.Second))
	items := en.drain()
	wantPoints(t, points(items, key), []string{"21.6"}, []time.Time{t0.Add(50 * time.Second)})
	if len(ofKind(items, queue.KindMetric)) != 1 {
		t.Errorf("metric items = %+v, want one", ofKind(items, queue.KindMetric))
	}
}

func TestEngine_ZeroGapWritesEachChange(t *testing.T) {
	en := newEnvWith(t, selection.Rules{}, 0)
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	c1, c2, c3 := t0.Add(time.Second), t0.Add(1200*time.Millisecond), t0.Add(1400*time.Millisecond)
	en.emit(&snap, kitchenTemp, "21.6", c1, c1)
	en.emit(&snap, kitchenTemp, "21.7", c2, c2)
	en.emit(&snap, kitchenTemp, "21.8", c3, c3)
	wantPoints(t, points(en.drain(), key), []string{"21.6", "21.7", "21.8"}, []time.Time{c1, c2, c3})
	en.e.EmitHeld(t0.Add(time.Minute))
	if items := en.drain(); len(items) != 0 {
		t.Fatalf("a zero gap held a value: %+v", items)
	}
}

func TestEngine_OddNumericStatesWriteNoPoint(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	air, floor, hum := "sensor.garage_temperature_air", "sensor.garage_temperature_floor", "sensor.kitchen_humidity"
	// Each state is odd. At +20s the gap from the sync is over, so a number would be a point.
	odd := t0.Add(20 * time.Second)
	en.emit(&snap, air, "12,5", odd, odd)
	en.emit(&snap, floor, "NaN", odd, odd)
	en.emit(&snap, hum, "", odd, odd)
	en.emit(&snap, kitchenTemp, "unknown", odd, odd)
	en.emit(&snap, "sensor.living_room_temperature", "hot", odd, odd)
	en.e.EmitHeld(t0.Add(time.Minute))
	en.e.Sample(t0.Add(5 * time.Minute))
	en.e.Sample(t0.Add(10 * time.Minute))
	items := en.drain()
	skipped := []string{entityKey(t, snap, air), entityKey(t, snap, floor), entityKey(t, snap, hum),
		entityKey(t, snap, kitchenTemp), entityKey(t, snap, "sensor.living_room_temperature"),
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
	// A good value after the odd one is a point.
	good := t0.Add(11 * time.Minute)
	en.emit(&snap, air, "13.5", good, good)
	wantPoints(t, points(en.drain(), entityKey(t, snap, air)), []string{"13.5"}, []time.Time{good})
}

func TestEngine_ARateOfOneChangeEachSecondGivesAboutOnePointEachGap(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	snap := snapshot(t)
	en.sync(snap, t0)
	en.drain()
	key := entityKey(t, snap, kitchenTemp)
	for i := range 60 {
		at := t0.Add(20*time.Second + time.Duration(i)*time.Second)
		en.emit(&snap, kitchenTemp, strconv.FormatFloat(30+float64(i)/10, 'f', 1, 64), at, at)
	}
	en.e.EmitHeld(t0.Add(80 * time.Second))
	got := points(en.drain(), key)
	if len(got) < 6 || len(got) > 12 {
		t.Fatalf("60 changes in 60 s gave %d points, want 6 to 12: %+v", len(got), got)
	}
	if last := got[len(got)-1]; last.Value != "35.9" || !last.At.Equal(t0.Add(79*time.Second)) {
		t.Errorf("the last point = %+v, want the last value of the burst at its own time", last)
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
	// The renamed entity keeps its memory: the sync did not write its value again.
	if got := points(items, key); len(got) != 0 {
		t.Errorf("the rename wrote points: %v", got)
	}
	// It keeps its key for samples. The first sample finds the point of the first sync. The second one repeats the value.
	en.e.Sample(t0.Add(5 * time.Minute))
	en.drain()
	en.e.Sample(t0.Add(10 * time.Minute))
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
	// The first value is a point at its change time, and it comes after the record.
	wantPoints(t, points(items, siteID+":regnew"), []string{"42.5"}, []time.Time{t0.Add(time.Minute)})
	if len(items) != 2 || items[0].Kind != queue.KindRecord || items[1].Kind != queue.KindMetric {
		t.Errorf("the record must come before its point: %+v", items)
	}
	// It is sampled from now on: the first sample finds the point, the second one repeats the value.
	en.e.Sample(t0.Add(5 * time.Minute))
	en.drain()
	en.e.Sample(t0.Add(10 * time.Minute))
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
	en.e.Sample(t0.Add(2 * time.Minute)) // the second sample repeats the numeric values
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
			if got := points(items, entityKey(t, snap, "sensor.kitchen_temperature")); len(got) != 1 {
				t.Errorf("first point of the kitchen temperature = %v", got)
			}
			// Events, samples and the unavailable check work. The first sample finds the points of the start.
			// The second sample repeats 5 numeric values and writes the climate values: 1 + 1 + 6 points.
			en.emitTo(e, &snap, "binary_sensor.garage_motion", "on", t0.Add(time.Second), t0.Add(time.Second))
			e.Sample(t0.Add(time.Minute))
			e.Sample(t0.Add(2 * time.Minute))
			e.CheckUnavailable(t0)
			got := en.drain()
			if len(ofKind(got, queue.KindMetric)) != 1+1+6 || len(ofKind(got, queue.KindState)) != 1 {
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

func TestEngine_MinPointGapIsTheOption(t *testing.T) {
	if got := newEnv(t, selection.Rules{}).e.MinPointGap(); got != defaultGap {
		t.Errorf("MinPointGap = %v, want %v", got, defaultGap)
	}
	if got := newEnvWith(t, selection.Rules{}, 0).e.MinPointGap(); got != 0 {
		t.Errorf("MinPointGap = %v, want 0", got)
	}
}

func TestEngine_EstimatePointsPerMonth(t *testing.T) {
	en := newEnv(t, selection.Rules{})
	en.sync(snapshot(t), t0)
	// Numeric series: 4 temperatures, humidity and the workshop sensor = 6, and the climate entity has 2.
	// On/off entities: 2 motion sensors, connectivity, 2 switches = 5.
	const month = 30 * 24 * time.Hour
	low, high := en.e.EstimatePointsPerMonth(5*time.Minute, 10*time.Second)
	wantLow := 6*int(month/(5*time.Minute)) + 2*int(month/(5*time.Minute)) + 5*720 + 4320
	wantHigh := 6*int(month/(10*time.Second)) + 2*int(month/(5*time.Minute)) + 5*720 + 4320
	if low != wantLow || high != wantHigh {
		t.Errorf("estimate = %d to %d, want %d to %d", low, high, wantLow, wantHigh)
	}
	low, high = en.e.EstimatePointsPerMonth(time.Hour, 0) // a gap of 0 counts 1 second
	if want := 8*720 + 5*720 + 4320; low != want {
		t.Errorf("low per hour = %d, want %d", low, want)
	}
	if want := 6*int(month/time.Second) + 2*720 + 5*720 + 4320; high != want {
		t.Errorf("high with a zero gap = %d, want %d", high, want)
	}
	if low, high := en.e.EstimatePointsPerMonth(0, time.Second); low != 0 || high != 0 {
		t.Errorf("estimate without a sample interval = %d to %d, want 0 to 0", low, high)
	}
}
