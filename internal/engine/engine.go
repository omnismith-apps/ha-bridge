// Package engine decides what ha-bridge writes to Omnismith. It turns the
// Home Assistant snapshot and events into queue items. It sends nothing
// itself: the publisher drains the queue.
package engine

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/hass"
	"github.com/omnismith-apps/ha-bridge/internal/model"
	"github.com/omnismith-apps/ha-bridge/internal/publish"
	"github.com/omnismith-apps/ha-bridge/internal/queue"
	"github.com/omnismith-apps/ha-bridge/internal/selection"
)

const (
	// unavailableAfter is how long an entity must stay unavailable before ha-bridge marks it.
	unavailableAfter = 5 * time.Minute
	// readWorkers is the most reads of Omnismith that run at the same time.
	readWorkers = 4
	// adoptTimeout limits the reads for an entity that becomes selected after the last sync.
	adoptTimeout = 15 * time.Second
	// resendsPerMonth and healthPerMonth are parts of the volume estimate:
	// one re-send each hour, and one health point each 10 minutes.
	resendsPerMonth = 720
	healthPerMonth  = 4320
)

// Reader reads records from Omnismith. *omni.Client satisfies it.
type Reader interface {
	EntityByKey(ctx context.Context, template, key string) (string, bool, error)
	EntityValues(ctx context.Context, id string, slugs ...string) (map[string]string, error)
}

// Options configure an Engine.
type Options struct {
	SiteID       string
	SiteName     string // the option site_name, empty when the user did not set it
	AddonVersion string
	Rules        selection.Rules
	Queue        *queue.Queue
	IDs          publish.IDs
	Reader       Reader
	Log          *slog.Logger
}

// availability is what Omnismith holds in ha_available for an entity.
type availability int

const (
	availUnknown availability = iota
	availTrue
	availFalse
)

// rec is what the engine knows about one record in Omnismith.
type rec struct {
	// dims are the text values of the record in Omnismith.
	dims map[string]string
	// deviceKey is the key of the device record that the entity record points to.
	// It is empty when the engine does not know it.
	deviceKey string
}

// ent is the memory of one selected entity.
type ent struct {
	key, entityID string
	kind          model.Kind
	last          hass.State

	state      string // ha_state in Omnismith
	stateKnown bool
	avail      availability
	since      time.Time // when the entity became unavailable. It is zero when the entity is available.

	value, target       float64 // latest numeric value, or the current and target temperature
	hasValue, hasTarget bool
	onoff               int
	hasOnOff            bool
	needPoint           bool // the next on/off value needs a point even when it is the same
}

// Engine decides what to write. One goroutine must call its methods.
type Engine struct {
	o   Options
	log *slog.Logger

	recs  map[string]*rec
	ents  map[string]*ent // by record key
	byID  map[string]*ent // by entity id
	order []*ent          // sorted by entity id
	view  view

	lastErr    string
	nonZero    bool // the last heartbeat had a queue depth or a drop count that was not zero
	siteLoaded bool
}

// view is the part of the last snapshot that the engine keeps.
type view struct {
	cfg     hass.Config
	areas   map[string]string
	devices map[string]hass.Device
	entries map[string]*hass.EntityEntry
	states  map[string]hass.State
}

// New makes an engine.
func New(o Options) *Engine {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Engine{o: o, log: o.Log, recs: map[string]*rec{}, ents: map[string]*ent{}, byID: map[string]*ent{},
		view: view{areas: map[string]string{}, devices: map[string]hass.Device{}, entries: map[string]*hass.EntityEntry{}, states: map[string]hass.State{}}}
}

func recordID(template, key string) string { return template + "\x00" + key }

func newView(snap hass.Snapshot) view {
	v := view{cfg: snap.Config, areas: map[string]string{}, devices: map[string]hass.Device{},
		entries: map[string]*hass.EntityEntry{}, states: map[string]hass.State{}}
	for _, a := range snap.Areas {
		v.areas[a.AreaID] = a.Name
	}
	for _, d := range snap.Devices {
		v.devices[d.ID] = d
	}
	for i := range snap.Entities {
		v.entries[snap.Entities[i].EntityID] = &snap.Entities[i]
	}
	for _, st := range snap.States {
		v.states[st.EntityID] = st
	}
	return v
}

// The text values that the engine compares for each template.
func dimSlugs(template string) []string {
	switch template {
	case catalog.TemplateSite:
		return []string{catalog.AttrName, catalog.AttrVersion, catalog.AttrAddonVersion}
	case catalog.TemplateDevice:
		return []string{catalog.AttrName, catalog.AttrManufacturer, catalog.AttrModel, catalog.AttrArea}
	}
	return []string{catalog.AttrName, catalog.AttrEntityID, catalog.AttrDomain, catalog.AttrDeviceClass, catalog.AttrUnit, catalog.AttrArea}
}

// readSlugs are the values that the engine reads from a record that exists.
func readSlugs(template string) []string {
	switch template {
	case catalog.TemplateSite:
		return append(dimSlugs(template), catalog.AttrLastError)
	case catalog.TemplateEntity:
		return append(dimSlugs(template), catalog.AttrState, catalog.AttrAvailable)
	}
	return dimSlugs(template)
}

// want is a record that the snapshot says must exist.
type want struct {
	rec       model.Record
	label     string
	bools     map[string]bool      // values for a new record only
	refs      map[string]queue.Ref // references for a new record
	deviceKey string               // the device record of an entity record
	ent       *ent                 // set for an entity record
	state     hass.State
}

// buildWants makes the list of wanted records: the site, the devices of the
// entities, then the entities. The order matters: a record can point to the
// records before it. The entities get their memory from e.ents when they have it.
func (e *Engine) buildWants(v view, states []hass.State, withSite bool) ([]*want, map[string]*ent) {
	var wants []*want
	site := e.siteRef()
	if withSite {
		rec := model.SiteRecord(e.o.SiteID, v.cfg, e.o.SiteName, e.o.AddonVersion)
		wants = append(wants, &want{rec: rec, label: rec.Attrs[catalog.AttrName].(string)}) //nolint:forcetypeassert // the name is a string
	}
	deviceWants := map[string]*want{}
	var deviceOrder []string
	var entityWants []*want
	ents := map[string]*ent{}
	for _, st := range states {
		entry := v.entries[st.EntityID]
		rec := model.EntityRecord(e.o.SiteID, entry, st, v.devices, v.areas)
		en := e.ents[rec.Key]
		if en == nil {
			en = &ent{key: rec.Key}
		}
		en.entityID = st.EntityID
		en.kind = model.KindOf(st.EntityID, st)
		ents[rec.Key] = en
		w := &want{rec: rec, label: st.EntityID, ent: en, state: st, bools: map[string]bool{},
			refs: map[string]queue.Ref{catalog.AttrSiteRef: site}}
		if !model.Unavailable(st.State) {
			w.bools[catalog.AttrAvailable] = true
		}
		if entry != nil && entry.DeviceID != "" {
			if dev, ok := v.devices[entry.DeviceID]; ok {
				dr := model.DeviceRecord(e.o.SiteID, dev, v.areas)
				w.deviceKey = dr.Key
				w.refs[catalog.AttrDeviceRef] = queue.Ref{Template: catalog.TemplateDevice, Key: dr.Key}
				if deviceWants[dr.Key] == nil {
					name, _ := dr.Attrs[catalog.AttrName].(string)
					deviceWants[dr.Key] = &want{rec: dr, label: name, refs: map[string]queue.Ref{catalog.AttrSiteRef: site}}
					deviceOrder = append(deviceOrder, dr.Key)
				}
			}
		}
		entityWants = append(entityWants, w)
	}
	slices.Sort(deviceOrder)
	for _, k := range deviceOrder {
		wants = append(wants, deviceWants[k])
	}
	return append(wants, entityWants...), ents
}

func (e *Engine) siteRef() queue.Ref {
	return queue.Ref{Template: catalog.TemplateSite, Key: model.SiteKey(e.o.SiteID)}
}

// remote is what Omnismith holds for a record that the engine does not know yet.
type remote struct {
	exists bool
	vals   map[string]string
}

// fetch reads the records that the engine does not know, up to 4 at the same time.
// It changes nothing in the engine, so an error leaves the engine as it was.
func (e *Engine) fetch(ctx context.Context, wants []*want) (map[string]*remote, error) {
	out := map[string]*remote{}
	var unknown []*want
	for _, w := range wants {
		if e.recs[recordID(w.rec.Template, w.rec.Key)] == nil {
			unknown = append(unknown, w)
		}
	}
	results := make([]remote, len(unknown))
	errs := make([]error, len(unknown))
	sem := make(chan struct{}, readWorkers)
	var wg sync.WaitGroup
	for i, w := range unknown {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			id, found, err := e.o.Reader.EntityByKey(ctx, w.rec.Template, w.rec.Key)
			if err != nil || !found {
				errs[i] = err
				return
			}
			vals, err := e.o.Reader.EntityValues(ctx, id, readSlugs(w.rec.Template)...)
			if err != nil {
				errs[i] = err
				return
			}
			e.o.IDs.SetID(w.rec.Template, w.rec.Key, id)
			results[i] = remote{exists: true, vals: vals}
		}()
	}
	wg.Wait()
	for i, w := range unknown {
		if errs[i] != nil {
			return nil, errs[i]
		}
		out[recordID(w.rec.Template, w.rec.Key)] = &results[i]
	}
	return out, nil
}

// syncWants brings Omnismith up to date with the wanted records. It reads
// the records that it does not know. It pushes a record only when the record
// is new or when a text value differs from what Omnismith holds.
func (e *Engine) syncWants(ctx context.Context, wants []*want) error {
	remotes, err := e.fetch(ctx, wants)
	if err != nil {
		return err
	}
	for _, w := range wants {
		rid := recordID(w.rec.Template, w.rec.Key)
		r := e.recs[rid]
		isNew := false
		if r == nil {
			r = &rec{dims: map[string]string{}}
			e.recs[rid] = r
			if rm := remotes[rid]; rm != nil && rm.exists {
				for _, slug := range dimSlugs(w.rec.Template) {
					r.dims[slug] = rm.vals[slug]
				}
				e.loadRemote(w, rm.vals)
			} else {
				isNew = true
			}
		}
		if err := e.pushRecord(w, r, isNew); err != nil {
			return err
		}
	}
	return nil
}

// loadRemote takes the memory of an entity or of the site from the values that Omnismith holds.
func (e *Engine) loadRemote(w *want, vals map[string]string) {
	switch w.rec.Template {
	case catalog.TemplateSite:
		if !e.siteLoaded {
			e.lastErr = vals[catalog.AttrLastError]
			e.siteLoaded = true
		}
	case catalog.TemplateEntity:
		w.ent.state, w.ent.stateKnown = vals[catalog.AttrState], true
		switch vals[catalog.AttrAvailable] {
		case "true", "1":
			w.ent.avail = availTrue
		case "false", "0":
			w.ent.avail = availFalse
		}
	}
}

// pushRecord pushes the record when it is new or its text values changed.
func (e *Engine) pushRecord(w *want, r *rec, isNew bool) error {
	want := map[string]string{}
	for k, v := range w.rec.Attrs {
		want[k], _ = v.(string)
	}
	attrs := map[string]string{}
	for _, slug := range dimSlugs(w.rec.Template) {
		if isNew {
			if want[slug] != "" {
				attrs[slug] = want[slug]
			}
		} else if want[slug] != r.dims[slug] {
			attrs[slug] = want[slug]
		}
	}
	var refs map[string]queue.Ref
	var bools map[string]bool
	switch {
	case isNew:
		refs, bools = w.refs, w.bools
		if w.ent != nil && bools[catalog.AttrAvailable] {
			w.ent.avail = availTrue
		}
	case w.ent != nil && r.deviceKey != "" && w.deviceKey != "" && r.deviceKey != w.deviceKey:
		refs = map[string]queue.Ref{catalog.AttrDeviceRef: w.refs[catalog.AttrDeviceRef]}
	}
	if w.ent != nil {
		r.deviceKey = w.deviceKey
	}
	if !isNew && len(attrs) == 0 && len(refs) == 0 {
		return nil
	}
	for slug, v := range attrs {
		r.dims[slug] = v
	}
	return e.o.Queue.Push(queue.Item{Kind: queue.KindRecord, Template: w.rec.Template, Key: w.rec.Key, Label: w.label,
		Attrs: attrs, Bools: bools, Refs: refs})
}

// Sync brings Omnismith up to date with a fresh snapshot. The runner calls
// it after each connection and after each registry change. It writes no
// text value that Omnismith holds already. It returns an error only when it
// cannot read Omnismith or write the queue.
func (e *Engine) Sync(ctx context.Context, snap hass.Snapshot, now time.Time) error {
	v := newView(snap)
	var states []hass.State
	for _, id := range selection.Select(e.o.Rules, snap) {
		states = append(states, v.states[id])
	}
	wants, ents := e.buildWants(v, states, true)
	if err := e.syncWants(ctx, wants); err != nil {
		return err
	}
	e.view = v
	e.ents = ents
	e.byID = make(map[string]*ent, len(ents))
	e.order = e.order[:0]
	for _, en := range ents {
		e.byID[en.entityID] = en
		e.order = append(e.order, en)
	}
	slices.SortFunc(e.order, func(a, b *ent) int { return strings.Compare(a.entityID, b.entityID) })
	for _, w := range wants {
		if w.ent != nil {
			if err := e.applyState(w.ent, w.state, now, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// adopt makes the record of an entity that the last sync did not select,
// and that a state change now selects. It returns nil for an entity that
// the last sync did not know at all: the registry tells about such an entity
// first, and the next sync takes it.
func (e *Engine) adopt(st hass.State) *ent {
	entry, hasEntry := e.view.entries[st.EntityID]
	_, hasState := e.view.states[st.EntityID]
	if !hasEntry && !hasState {
		return nil
	}
	if !selection.Selected(e.o.Rules, entry, st) {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), adoptTimeout)
	defer cancel()
	wants, ents := e.buildWants(e.view, []hass.State{st}, false)
	if err := e.syncWants(ctx, wants); err != nil {
		e.log.Warn("cannot add an entity to Omnismith yet", "entity", st.EntityID, "error", err)
		return nil
	}
	for key, en := range ents {
		e.ents[key] = en
		e.byID[en.entityID] = en
		e.order = append(e.order, en)
	}
	slices.SortFunc(e.order, func(a, b *ent) int { return strings.Compare(a.entityID, b.entityID) })
	return e.byID[st.EntityID]
}

// Handle takes one event from Home Assistant. Only state changes of
// selected entities matter. The runner handles the other events.
func (e *Engine) Handle(ev hass.Event, now time.Time) {
	if ev.Type != hass.EventStateChanged || ev.State == nil || ev.State.New == nil {
		return
	}
	st := *ev.State.New
	if st.EntityID == "" {
		st.EntityID = ev.State.EntityID
	}
	en := e.byID[st.EntityID]
	if en == nil {
		if en = e.adopt(st); en == nil {
			return
		}
	}
	if err := e.applyState(en, st, now, false); err != nil {
		e.log.Error("cannot queue a write", "entity", st.EntityID, "error", err)
	}
}

// applyState updates the memory of an entity with a state. It queues the
// writes that follow. At sync, an on/off value that is new to the engine gets
// its point at the time of the sync and not at the time of the last change.
func (e *Engine) applyState(en *ent, st hass.State, now time.Time, atSync bool) error {
	en.last = st
	at := st.LastChanged
	if at.IsZero() {
		at = now
	}
	if model.Unavailable(st.State) {
		if en.since.IsZero() {
			en.since = at
		}
		en.hasValue, en.hasTarget = false, false
		en.needPoint = true
		return nil
	}
	en.since = time.Time{}
	if en.avail != availTrue {
		err := e.pushState(catalog.TemplateEntity, en.key, en.entityID, nil, map[string]bool{catalog.AttrAvailable: true}, at)
		if err != nil {
			return err
		}
		en.avail = availTrue
	}
	switch en.kind {
	case model.KindNumeric:
		en.value, en.hasValue = model.Numeric(st.State)
	case model.KindOnOff:
		v, ok := model.OnOff(st.State)
		if !ok {
			return nil
		}
		if !en.hasOnOff || en.onoff != v || en.needPoint {
			pointAt := at
			if atSync && !en.hasOnOff {
				pointAt = now
			}
			err := e.pushMetric(catalog.TemplateEntity, en.key, en.entityID, queue.Metric{Slug: catalog.AttrValue, Value: model.FormatValue(float64(v)), At: pointAt})
			if err != nil {
				return err
			}
		}
		en.onoff, en.hasOnOff, en.needPoint = v, true, false
	default:
		if model.Domain(st.EntityID) == "climate" {
			en.value, en.target, en.hasValue, en.hasTarget = model.ClimateValues(st)
		}
		if !en.stateKnown || en.state != st.State {
			err := e.pushState(catalog.TemplateEntity, en.key, en.entityID, map[string]string{catalog.AttrState: st.State}, nil, at)
			if err != nil {
				return err
			}
			en.state, en.stateKnown = st.State, true
		}
	}
	return nil
}

func (e *Engine) pushState(template, key, label string, attrs map[string]string, bools map[string]bool, at time.Time) error {
	return e.o.Queue.Push(queue.Item{Kind: queue.KindState, Template: template, Key: key, Label: label, Attrs: attrs, Bools: bools, At: at})
}

func (e *Engine) pushMetric(template, key, label string, points ...queue.Metric) error {
	return e.o.Queue.Push(queue.Item{Kind: queue.KindMetric, Template: template, Key: key, Label: label, Metrics: points})
}

// logPushError logs an error of the queue. The queue is on disk, so an error here is rare and serious.
func (e *Engine) logPushError(err error) {
	if err != nil {
		e.log.Error("cannot queue a write", "error", err)
	}
}

// Sample queues the latest numeric value of each numeric entity, with the
// time of the sample. A climate entity gets its current and target temperature.
// An entity that is unavailable or has no number gets no point.
func (e *Engine) Sample(now time.Time) {
	for _, en := range e.order {
		var points []queue.Metric
		switch {
		case en.kind == model.KindNumeric && en.hasValue:
			points = append(points, queue.Metric{Slug: catalog.AttrValue, Value: model.FormatValue(en.value), At: now})
		case en.kind == model.KindOther && model.Domain(en.entityID) == "climate":
			if en.hasValue {
				points = append(points, queue.Metric{Slug: catalog.AttrValue, Value: model.FormatValue(en.value), At: now})
			}
			if en.hasTarget {
				points = append(points, queue.Metric{Slug: catalog.AttrTargetValue, Value: model.FormatValue(en.target), At: now})
			}
		}
		if len(points) > 0 {
			e.logPushError(e.pushMetric(catalog.TemplateEntity, en.key, en.entityID, points...))
		}
	}
}

// ResendOnOff queues the current 0 or 1 of each on/off entity, so that a
// value that does not change for days still has points.
func (e *Engine) ResendOnOff(now time.Time) {
	for _, en := range e.order {
		if en.kind != model.KindOnOff || !en.hasOnOff || !en.since.IsZero() {
			continue
		}
		e.logPushError(e.pushMetric(catalog.TemplateEntity, en.key, en.entityID,
			queue.Metric{Slug: catalog.AttrValue, Value: model.FormatValue(float64(en.onoff)), At: now}))
	}
}

// CheckUnavailable marks each entity that has been unavailable for 5
// minutes or more. The mark carries the time when the entity became unavailable.
func (e *Engine) CheckUnavailable(now time.Time) {
	for _, en := range e.order {
		if en.since.IsZero() || now.Sub(en.since) < unavailableAfter || en.avail == availFalse {
			continue
		}
		err := e.pushState(catalog.TemplateEntity, en.key, en.entityID, nil, map[string]bool{catalog.AttrAvailable: false}, en.since)
		if err != nil {
			e.logPushError(err)
			continue
		}
		en.avail = availFalse
	}
}

// Heartbeat queues the health of the add-on on the site record. The runner
// calls it after a flush that worked. It writes the time of the heartbeat,
// the last error when it changed, and the queue depth and the number of dropped points when they matter.
func (e *Engine) Heartbeat(now time.Time, queueDepth int, dropped uint64, lastErr string) {
	key := model.SiteKey(e.o.SiteID)
	attrs := map[string]string{catalog.AttrLastSeenAt: now.UTC().Format(time.RFC3339)}
	if lastErr != e.lastErr {
		attrs[catalog.AttrLastError] = lastErr
		e.lastErr = lastErr
	}
	e.logPushError(e.pushState(catalog.TemplateSite, key, "site", attrs, nil, now))
	nonZero := queueDepth != 0 || dropped != 0
	if nonZero || e.nonZero {
		e.logPushError(e.pushMetric(catalog.TemplateSite, key, "site",
			queue.Metric{Slug: catalog.AttrQueueDepth, Value: model.FormatValue(float64(queueDepth)), At: now},
			queue.Metric{Slug: catalog.AttrDroppedPoints, Value: model.FormatValue(float64(dropped)), At: now}))
	}
	e.nonZero = nonZero
}

// PlanLine is one record that a snapshot gives.
type PlanLine struct {
	Template, Key, Name string
}

// Plan describes what ha-bridge would create for a snapshot. It reads and
// writes nothing. It returns the records, the number of selected entities
// and the estimate of metric points in 30 days.
func Plan(o Options, snap hass.Snapshot, sample time.Duration) (lines []PlanLine, selected, estimate int) {
	e := New(o)
	v := newView(snap)
	var states []hass.State
	for _, id := range selection.Select(o.Rules, snap) {
		states = append(states, v.states[id])
	}
	wants, ents := e.buildWants(v, states, true)
	for _, w := range wants {
		name, _ := w.rec.Attrs[catalog.AttrName].(string)
		lines = append(lines, PlanLine{Template: w.rec.Template, Key: w.rec.Key, Name: name})
	}
	for _, en := range ents {
		e.order = append(e.order, en)
	}
	return lines, len(e.order), e.EstimatePointsPerMonth(sample)
}

// SelectedCount returns the number of entities that the last sync selected.
func (e *Engine) SelectedCount() int { return len(e.order) }

// EstimatePointsPerMonth estimates the metric points that the selection
// makes in 30 days: each numeric series once for each sample, each on/off
// entity once for each hourly re-send, and the health points.
func (e *Engine) EstimatePointsPerMonth(sample time.Duration) int {
	if sample <= 0 {
		return 0
	}
	series, onoff := 0, 0
	for _, en := range e.order {
		switch {
		case en.kind == model.KindNumeric:
			series++
		case en.kind == model.KindOnOff:
			onoff++
		case model.Domain(en.entityID) == "climate":
			series += 2
		}
	}
	return series*int(30*24*time.Hour/sample) + onoff*resendsPerMonth + healthPerMonth
}
