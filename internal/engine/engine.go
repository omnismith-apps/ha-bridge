// Package engine decides what ha-bridge writes to Omnismith. It turns the
// Home Assistant snapshot and events into queue items. It sends nothing
// itself: the publisher drains the queue.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/omnismith-apps/go-kit/omni"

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
	// resendsPerMonth and healthPerMonth are parts of the volume estimate:
	// one re-send each hour, and one health point each 10 minutes.
	resendsPerMonth = 720
	healthPerMonth  = 4320
	// memoryGroup is the group of the queue memory that holds what the engine knows about the records.
	memoryGroup = "engine"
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
	// Memory keeps what the engine knows about the records, so that a restart needs no read of Omnismith.
	// It can be nil. Then the engine reads each record after a restart.
	Memory queue.Memory
	// MinPointGap is the time that the engine waits between two points of one numeric value.
	// A burst of changes gives about one point for each gap. Zero writes each change.
	MinPointGap time.Duration
	Log         *slog.Logger
}

// availability is what Omnismith holds in ha_available for an entity.
type availability int

const (
	availUnknown availability = iota
	availTrue
	availFalse
)

// rec is what the engine knows about one record in Omnismith. The engine
// keeps it in the queue memory, so that it survives a restart.
type rec struct {
	// dims are the text values of the record in Omnismith.
	dims map[string]string
	// deviceKey is the key of the device record that the entity record points to.
	// It is empty when the engine does not know it.
	deviceKey string
	// state is ha_state, and avail is ha_available, of an entity record.
	state      string
	stateKnown bool
	avail      availability
	// lastErr is ha_last_error of the site record.
	lastErr string
	// unchecked is true when the engine queued the record without a read of Omnismith, because Omnismith did not answer.
	// The engine reads the record again later.
	unchecked bool
}

// recJSON is the form of a rec in the queue memory.
type recJSON struct {
	Dims       map[string]string `json:"dims,omitempty"`
	DeviceKey  string            `json:"device_key,omitempty"`
	State      string            `json:"state,omitempty"`
	StateKnown bool              `json:"state_known,omitempty"`
	Avail      int               `json:"avail,omitempty"`
	LastErr    string            `json:"last_error,omitempty"`
	Unchecked  bool              `json:"unchecked,omitempty"`
}

// ent is the memory of one selected entity.
type ent struct {
	key, rid, entityID string
	kind               model.Kind
	last               hass.State
	r                  *rec

	since time.Time // when the entity became unavailable. It is zero when the entity is available.

	value, target       float64 // latest numeric value, or the current and target temperature
	hasValue, hasTarget bool
	onoff               int
	hasOnOff            bool
	needPoint           bool // the next on/off value needs a point even when it is the same

	// The throttle of a numeric entity. The engine keeps it in memory only.
	lastPoint        string    // the formatted value of the last point that the engine queued. Empty means no point yet.
	nextPointAt      time.Time // the earliest change time for the next leading point
	lastPointAt      time.Time // the time of the last point that the engine queued
	held             heldPoint // the last change that came inside the gap
	pointSinceSample bool      // the engine queued a point after the previous Sample
}

// heldPoint is a numeric change that waits for the end of the gap.
type heldPoint struct {
	value string
	at    time.Time
	ok    bool
}

// Engine decides what to write. One goroutine must call its methods, except SelectedCount and Unchecked.
type Engine struct {
	o   Options
	log *slog.Logger

	recs  map[string]*rec
	ents  map[string]*ent // by record key
	byID  map[string]*ent // by entity id
	order []*ent          // sorted by entity id
	view  view

	lastErr string
	nonZero bool // the last heartbeat had a queue depth or a drop count that was not zero

	out   []queue.Item    // the items of the call that runs. commit pushes them in one transaction.
	dirty map[string]bool // the records whose memory changed

	selected  atomic.Int64
	unchecked atomic.Int64
}

// view is the part of the last snapshot that the engine keeps.
type view struct {
	cfg     hass.Config
	areas   map[string]string
	devices map[string]hass.Device
	entries map[string]*hass.EntityEntry
	states  map[string]hass.State
}

// New makes an engine. When Options.Memory is set, the engine loads what it knew at the last run.
func New(o Options) *Engine {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	e := &Engine{o: o, log: o.Log, recs: map[string]*rec{}, ents: map[string]*ent{}, byID: map[string]*ent{}, dirty: map[string]bool{},
		view: view{areas: map[string]string{}, devices: map[string]hass.Device{}, entries: map[string]*hass.EntityEntry{}, states: map[string]hass.State{}}}
	e.loadMemory()
	return e
}

// loadMemory reads the records that the engine stored at the last run.
func (e *Engine) loadMemory() {
	if e.o.Memory == nil {
		return
	}
	stored, err := e.o.Memory.LoadMemory(memoryGroup)
	if err != nil {
		e.log.Warn("cannot read the memory of the engine: the engine reads the records from Omnismith", "error", err)
		return
	}
	for rid, raw := range stored {
		var j recJSON
		if err := json.Unmarshal(raw, &j); err != nil {
			continue
		}
		if j.Dims == nil {
			j.Dims = map[string]string{}
		}
		e.recs[rid] = &rec{dims: j.Dims, deviceKey: j.DeviceKey, state: j.State, stateKnown: j.StateKnown,
			avail: availability(j.Avail), lastErr: j.LastErr, unchecked: j.Unchecked}
	}
	if site := e.recs[recordID(catalog.TemplateSite, model.SiteKey(e.o.SiteID))]; site != nil {
		e.lastErr = site.lastErr
	}
	e.countUnchecked()
}

func (e *Engine) markDirty(rid string) { e.dirty[rid] = true }

// persist writes the records whose memory changed.
func (e *Engine) persist() error {
	if e.o.Memory == nil || len(e.dirty) == 0 {
		return nil
	}
	values := make(map[string][]byte, len(e.dirty))
	for rid := range e.dirty {
		r := e.recs[rid]
		if r == nil {
			continue
		}
		raw, err := json.Marshal(recJSON{Dims: r.dims, DeviceKey: r.deviceKey, State: r.state, StateKnown: r.stateKnown,
			Avail: int(r.avail), LastErr: r.lastErr, Unchecked: r.unchecked})
		if err != nil {
			return err
		}
		values[rid] = raw
	}
	if err := e.o.Memory.PutMemory(memoryGroup, values); err != nil {
		return err
	}
	e.dirty = map[string]bool{}
	return nil
}

func (e *Engine) countUnchecked() {
	var n int64
	for _, r := range e.recs {
		if r.unchecked {
			n++
		}
	}
	e.unchecked.Store(n)
}

// Unchecked returns the number of records that the engine queued without a read of Omnismith. It is safe to call from any goroutine.
func (e *Engine) Unchecked() int { return int(e.unchecked.Load()) }

// emit adds an item to the output of the call that runs.
func (e *Engine) emit(it queue.Item) { e.out = append(e.out, it) }

// commit pushes the items of the call in one transaction, and then stores the
// memory. It pushes the items first: after a crash between the two steps, the
// engine queues an item again. It never loses one.
func (e *Engine) commit() error {
	e.countUnchecked()
	e.selected.Store(int64(len(e.order)))
	if len(e.out) > 0 {
		items := e.out
		e.out = nil
		if err := e.o.Queue.PushMany(items); err != nil {
			return err
		}
	}
	return e.persist()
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
			en = &ent{key: rec.Key, rid: recordID(catalog.TemplateEntity, rec.Key)}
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

// remote is what Omnismith holds for a record that the engine reads. When
// err is set, the read failed with a temporary error, and the engine does not know the record.
type remote struct {
	exists bool
	vals   map[string]string
	err    error
}

// temporary tells whether an error of Omnismith can end by itself: a network
// error, a timeout, a 408, a 429 and a 5xx. A refused token is not temporary.
func temporary(err error) bool {
	var api *omni.APIError
	if errors.As(err, &api) {
		return api.Status == 408 || api.Status == 429 || api.Status >= 500
	}
	return !errors.Is(err, context.Canceled)
}

// fetch reads the records that the engine does not know, and the records that
// it did not check, up to 4 at the same time. After the first temporary error
// it reads nothing more, because the other reads would fail too. A read that
// fails with a temporary error gives a remote with err set. Any other error
// ends the fetch. The fetch changes nothing in the engine.
func (e *Engine) fetch(ctx context.Context, wants []*want) (map[string]*remote, error) {
	var todo []*want
	for _, w := range wants {
		if r := e.recs[recordID(w.rec.Template, w.rec.Key)]; r == nil || r.unchecked {
			todo = append(todo, w)
		}
	}
	results := make([]remote, len(todo))
	var offline atomic.Bool
	var mu sync.Mutex
	var fatal error
	fail := func(i int, err error) {
		if ctx.Err() == nil && temporary(err) {
			offline.Store(true)
			results[i].err = err
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if fatal == nil {
			fatal = err
		}
	}
	sem := make(chan struct{}, readWorkers)
	var wg sync.WaitGroup
	for i, w := range todo {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if offline.Load() {
				results[i].err = errors.New("the server of Omnismith does not answer")
				return
			}
			id, found, err := e.o.Reader.EntityByKey(ctx, w.rec.Template, w.rec.Key)
			if err != nil {
				fail(i, err)
				return
			}
			if !found {
				return
			}
			vals, err := e.o.Reader.EntityValues(ctx, id, readSlugs(w.rec.Template)...)
			if errors.Is(err, omni.ErrNotFound) {
				return
			}
			if err != nil {
				fail(i, err)
				return
			}
			e.o.IDs.SetID(w.rec.Template, w.rec.Key, id)
			results[i] = remote{exists: true, vals: vals}
		}()
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if fatal != nil {
		return nil, fatal
	}
	out := make(map[string]*remote, len(todo))
	for i, w := range todo {
		out[recordID(w.rec.Template, w.rec.Key)] = &results[i]
	}
	return out, nil
}

// applyWants brings Omnismith up to date with the wanted records. A record
// that the engine does not know is new when Omnismith says that it is not
// there. It is also new and not checked when the read failed or the caller
// made no read (the remotes are nil). A record that the engine knows is
// pushed only when a text value differs. A record that Omnismith holds gives
// its values to the engine.
func (e *Engine) applyWants(wants []*want, remotes map[string]*remote) {
	for _, w := range wants {
		rid := recordID(w.rec.Template, w.rec.Key)
		r := e.recs[rid]
		rm := remotes[rid]
		isNew := false
		switch {
		case r == nil:
			r = &rec{dims: map[string]string{}}
			e.recs[rid] = r
			e.markDirty(rid)
			switch {
			case rm != nil && rm.exists:
				e.loadRemote(rid, w, r, rm.vals)
			case rm != nil && rm.err == nil:
				isNew = true
			default:
				isNew, r.unchecked = true, true
			}
		case r.unchecked && rm != nil && rm.exists:
			e.loadRemote(rid, w, r, rm.vals)
		}
		if w.ent != nil {
			w.ent.r = r
		}
		e.pushRecord(rid, w, r, isNew)
	}
}

// loadRemote takes the memory of a record from the values that Omnismith holds.
func (e *Engine) loadRemote(rid string, w *want, r *rec, vals map[string]string) {
	e.markDirty(rid)
	r.dims = map[string]string{}
	for _, slug := range dimSlugs(w.rec.Template) {
		r.dims[slug] = vals[slug]
	}
	r.unchecked = false
	switch w.rec.Template {
	case catalog.TemplateSite:
		r.lastErr = vals[catalog.AttrLastError]
		e.lastErr = r.lastErr
	case catalog.TemplateEntity:
		r.state, r.stateKnown = vals[catalog.AttrState], true
		r.avail = availUnknown
		switch vals[catalog.AttrAvailable] {
		case "true", "1":
			r.avail = availTrue
		case "false", "0":
			r.avail = availFalse
		}
	}
}

// pushRecord queues the record when it is new or its text values changed.
func (e *Engine) pushRecord(rid string, w *want, r *rec, isNew bool) {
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
			r.avail = availTrue
		}
	case w.ent != nil && r.deviceKey != "" && w.deviceKey != "" && r.deviceKey != w.deviceKey:
		refs = map[string]queue.Ref{catalog.AttrDeviceRef: w.refs[catalog.AttrDeviceRef]}
	}
	if w.ent != nil && r.deviceKey != w.deviceKey {
		r.deviceKey = w.deviceKey
		e.markDirty(rid)
	}
	if !isNew && len(attrs) == 0 && len(refs) == 0 {
		return
	}
	e.markDirty(rid)
	for slug, v := range attrs {
		r.dims[slug] = v
	}
	e.emit(queue.Item{Kind: queue.KindRecord, Template: w.rec.Template, Key: w.rec.Key, Label: w.label, Attrs: attrs, Bools: bools, Refs: refs})
}

// Sync brings Omnismith up to date with a fresh snapshot. The runner calls
// it after each connection and after each registry change. It writes no
// text value that Omnismith holds already. A record that the engine does not
// know is read from Omnismith. When Omnismith does not answer, the engine
// queues the record as new and marks it as not checked: the next sync reads
// it again. Sync returns an error only for an error that a wait does not
// fix, for example a refused token, or when it cannot write the queue.
func (e *Engine) Sync(ctx context.Context, snap hass.Snapshot, now time.Time) error {
	v := newView(snap)
	var states []hass.State
	for _, id := range selection.Select(e.o.Rules, snap) {
		states = append(states, v.states[id])
	}
	wants, ents := e.buildWants(v, states, true)
	remotes, err := e.fetch(ctx, wants)
	if err != nil {
		return err
	}
	e.applyWants(wants, remotes)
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
			e.applyState(w.ent, w.state, now, true)
		}
	}
	return e.commit()
}

// adopt makes the record of an entity that the last sync did not select,
// and that a state change now selects. It reads nothing: the record is
// queued as new and not checked, and the next sync reads it. It returns nil
// for an entity that the last sync did not know at all: the registry tells
// about such an entity first, and the next sync takes it.
func (e *Engine) adopt(st hass.State) *ent {
	entry, hasEntry := e.view.entries[st.EntityID]
	_, hasState := e.view.states[st.EntityID]
	if !hasEntry && !hasState {
		return nil
	}
	if !selection.Selected(e.o.Rules, entry, st) {
		return nil
	}
	wants, ents := e.buildWants(e.view, []hass.State{st}, false)
	e.applyWants(wants, nil)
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
	e.applyState(en, st, now, false)
	if err := e.commit(); err != nil {
		e.log.Error("cannot queue a write", "entity", st.EntityID, "error", err)
	}
}

// applyState updates the memory of an entity with a state. It queues the
// writes that follow. At sync, an on/off value that is new to the engine gets
// its point at the time of the sync and not at the time of the last change.
// A numeric value follows the rules of applyNumeric.
func (e *Engine) applyState(en *ent, st hass.State, now time.Time, atSync bool) {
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
		e.forgetNumeric(en)
		return
	}
	en.since = time.Time{}
	if en.r.avail != availTrue {
		e.emitState(catalog.TemplateEntity, en.key, en.entityID, nil, map[string]bool{catalog.AttrAvailable: true}, at)
		en.r.avail = availTrue
		e.markDirty(en.rid)
	}
	switch en.kind {
	case model.KindNumeric:
		e.applyNumeric(en, st.State, at, now, atSync)
	case model.KindOnOff:
		v, ok := model.OnOff(st.State)
		if !ok {
			return
		}
		if !en.hasOnOff || en.onoff != v || en.needPoint {
			pointAt := at
			if atSync && !en.hasOnOff {
				pointAt = now
			}
			e.emitMetric(catalog.TemplateEntity, en.key, en.entityID, queue.Metric{Slug: catalog.AttrValue, Value: model.FormatValue(float64(v)), At: pointAt})
		}
		en.onoff, en.hasOnOff, en.needPoint = v, true, false
	default:
		if model.Domain(st.EntityID) == "climate" {
			en.value, en.target, en.hasValue, en.hasTarget = model.ClimateValues(st)
		}
		if !en.r.stateKnown || en.r.state != st.State {
			e.emitState(catalog.TemplateEntity, en.key, en.entityID, map[string]string{catalog.AttrState: st.State}, nil, at)
			en.r.state, en.r.stateKnown = st.State, true
			e.markDirty(en.rid)
		}
	}
}

// applyNumeric handles a new state of a numeric entity. The engine writes a
// point for each change. A burst of changes gives about one point for each
// gap, and at most two points in one gap (a leading point and a held point):
//
//   - At sync, a value that differs from the last point is a point. The gap does not apply.
//   - A value that equals the last point is no change. It queues nothing and drops a held value.
//   - A change at or after the end of the gap is a point. It drops a held value.
//   - A change inside the gap is held. A later change replaces it. EmitHeld queues it.
//   - A state without a valid number is no value. It queues a held value first. The next valid value is a change.
func (e *Engine) applyNumeric(en *ent, state string, at, now time.Time, atSync bool) {
	v, ok := model.Numeric(state)
	en.value, en.hasValue = v, ok
	if !ok {
		e.forgetNumeric(en)
		return
	}
	s := model.FormatValue(v)
	switch {
	case s == en.lastPoint:
		en.held = heldPoint{}
	case atSync:
		pointAt := at
		if en.lastPoint == "" {
			pointAt = now
		}
		e.emitNumeric(en, s, pointAt)
	case !at.Before(en.nextPointAt):
		e.emitNumeric(en, s, at)
	default:
		en.held = heldPoint{value: s, at: at, ok: true}
	}
}

// forgetNumeric makes the entity a numeric entity without a value: the next
// valid value is a change. A held value is a real value from before the
// break, so the engine queues it at its own time first. It keeps nextPointAt,
// so that a flapping entity does not break the gap.
func (e *Engine) forgetNumeric(en *ent) {
	if en.held.ok {
		e.emitNumeric(en, en.held.value, en.held.at)
	}
	en.lastPoint = ""
	en.held = heldPoint{}
}

// pointTime gives the time for a new point of a numeric entity. The points of
// one entity never go back in time: a time that is not after the last point
// becomes the time of the last point plus 1 microsecond. It stores the result.
func (en *ent) pointTime(at time.Time) time.Time {
	if floor := en.lastPointAt.Add(time.Microsecond); at.Before(floor) {
		at = floor
	}
	en.lastPointAt = at
	return at
}

// emitNumeric queues a point of a numeric entity and starts a new gap after the time of the point.
func (e *Engine) emitNumeric(en *ent, value string, at time.Time) {
	at = en.pointTime(at)
	e.emitMetric(catalog.TemplateEntity, en.key, en.entityID, queue.Metric{Slug: catalog.AttrValue, Value: value, At: at})
	en.lastPoint = value
	en.pointSinceSample = true
	en.held = heldPoint{}
	en.nextPointAt = at.Add(e.o.MinPointGap)
}

func (e *Engine) emitState(template, key, label string, attrs map[string]string, bools map[string]bool, at time.Time) {
	e.emit(queue.Item{Kind: queue.KindState, Template: template, Key: key, Label: label, Attrs: attrs, Bools: bools, At: at})
}

func (e *Engine) emitMetric(template, key, label string, points ...queue.Metric) {
	e.emit(queue.Item{Kind: queue.KindMetric, Template: template, Key: key, Label: label, Metrics: points})
}

// commitOrLog commits the output of a call that has no error to return.
func (e *Engine) commitOrLog() {
	if err := e.commit(); err != nil {
		e.log.Error("cannot queue a write", "error", err)
	}
}

// EmitHeld queues the held value of each numeric entity whose gap is over.
// The point has the time of the change, not the time of this call. The runner
// calls it on each flush tick.
func (e *Engine) EmitHeld(now time.Time) {
	for _, en := range e.order {
		if en.held.ok && !now.Before(en.nextPointAt) {
			e.emitNumeric(en, en.held.value, en.held.at)
		}
	}
	e.commitOrLog()
}

// EmitAllHeld queues the held value of each numeric entity at its own time.
// It ignores the gap. The runner calls it when it stops: a held value lives in
// memory only, and the queue is on disk.
func (e *Engine) EmitAllHeld() {
	for _, en := range e.order {
		if en.held.ok {
			e.emitNumeric(en, en.held.value, en.held.at)
		}
	}
	e.commitOrLog()
}

// Sample is the keepalive of the numeric values. It queues the current value,
// with the time of the sample, of each numeric entity that got no point since
// the previous Sample. An entity that waits for the end of its gap gets no
// repeat, because its held point comes. An entity that is unavailable or has
// no number gets no point. A climate entity gets its current and target
// temperature on each call.
func (e *Engine) Sample(now time.Time) {
	for _, en := range e.order {
		switch {
		case en.kind == model.KindNumeric:
			if en.hasValue && !en.pointSinceSample && !en.held.ok {
				s := model.FormatValue(en.value)
				e.emitMetric(catalog.TemplateEntity, en.key, en.entityID, queue.Metric{Slug: catalog.AttrValue, Value: s, At: en.pointTime(now)})
				en.lastPoint = s
			}
			en.pointSinceSample = false
		case en.kind == model.KindOther && model.Domain(en.entityID) == "climate":
			var points []queue.Metric
			if en.hasValue {
				points = append(points, queue.Metric{Slug: catalog.AttrValue, Value: model.FormatValue(en.value), At: now})
			}
			if en.hasTarget {
				points = append(points, queue.Metric{Slug: catalog.AttrTargetValue, Value: model.FormatValue(en.target), At: now})
			}
			if len(points) > 0 {
				e.emitMetric(catalog.TemplateEntity, en.key, en.entityID, points...)
			}
		}
	}
	e.commitOrLog()
}

// ResendOnOff queues the current 0 or 1 of each on/off entity, so that a
// value that does not change for days still has points.
func (e *Engine) ResendOnOff(now time.Time) {
	for _, en := range e.order {
		if en.kind != model.KindOnOff || !en.hasOnOff || !en.since.IsZero() {
			continue
		}
		e.emitMetric(catalog.TemplateEntity, en.key, en.entityID,
			queue.Metric{Slug: catalog.AttrValue, Value: model.FormatValue(float64(en.onoff)), At: now})
	}
	e.commitOrLog()
}

// CheckUnavailable marks each entity that has been unavailable for 5
// minutes or more. The mark carries the time when the entity became unavailable.
func (e *Engine) CheckUnavailable(now time.Time) {
	for _, en := range e.order {
		if en.since.IsZero() || now.Sub(en.since) < unavailableAfter || en.r.avail == availFalse {
			continue
		}
		e.emitState(catalog.TemplateEntity, en.key, en.entityID, nil, map[string]bool{catalog.AttrAvailable: false}, en.since)
		en.r.avail = availFalse
		e.markDirty(en.rid)
	}
	e.commitOrLog()
}

// Heartbeat queues the health of the add-on on the site record. The runner
// calls it after a flush that worked. It writes the time of the heartbeat.
// It writes the last error, in an item of its own, when the error changed.
// It writes the queue depth and the number of dropped points when they matter.
func (e *Engine) Heartbeat(now time.Time, queueDepth int, dropped uint64, lastErr string) {
	key := model.SiteKey(e.o.SiteID)
	e.emitState(catalog.TemplateSite, key, "site", map[string]string{catalog.AttrLastSeenAt: now.UTC().Format(time.RFC3339)}, nil, now)
	if lastErr != e.lastErr {
		e.emitState(catalog.TemplateSite, key, "site", map[string]string{catalog.AttrLastError: lastErr}, nil, now)
		e.lastErr = lastErr
		if r := e.recs[recordID(catalog.TemplateSite, key)]; r != nil {
			r.lastErr = lastErr
			e.markDirty(recordID(catalog.TemplateSite, key))
		}
	}
	nonZero := queueDepth != 0 || dropped != 0
	if nonZero || e.nonZero {
		e.emitMetric(catalog.TemplateSite, key, "site",
			queue.Metric{Slug: catalog.AttrQueueDepth, Value: model.FormatValue(float64(queueDepth)), At: now},
			queue.Metric{Slug: catalog.AttrDroppedPoints, Value: model.FormatValue(float64(dropped)), At: now})
	}
	e.nonZero = nonZero
	e.commitOrLog()
}

// PlanLine is one record that a snapshot gives.
type PlanLine struct {
	Template, Key, Name string
}

// Plan describes what ha-bridge would create for a snapshot. It reads and
// writes nothing. It returns the records, the number of selected entities
// and the low and high estimate of metric points in 30 days. The gap is
// Options.MinPointGap.
func Plan(o Options, snap hass.Snapshot, sample time.Duration) (lines []PlanLine, selected, low, high int) {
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
	low, high = e.EstimatePointsPerMonth(sample, o.MinPointGap)
	return lines, len(e.order), low, high
}

// MinPointGap returns the minimum point gap of the engine. Zero means that each numeric change is a point.
func (e *Engine) MinPointGap() time.Duration { return e.o.MinPointGap }

// SelectedCount returns the number of entities that the last sync selected. It is safe to call from any goroutine.
func (e *Engine) SelectedCount() int { return int(e.selected.Load()) }

// EstimatePointsPerMonth estimates the metric points that the selection
// makes in 30 days. Each on/off entity makes one point for each hourly
// re-send, and the health points are one for each 10 minutes. The low
// estimate counts each numeric series once for each sample, which is the
// rate of a value that does not change. The high estimate counts each
// numeric series once for each gap (at least 1 second), which is the rate of
// a value that changes all the time. A climate entity counts as 2 series
// once for each sample. A sample of 0 or less gives 0 and 0.
func (e *Engine) EstimatePointsPerMonth(sample, gap time.Duration) (low, high int) {
	if sample <= 0 {
		return 0, 0
	}
	const month = 30 * 24 * time.Hour
	numeric, climate, onoff := 0, 0, 0
	for _, en := range e.order {
		switch {
		case en.kind == model.KindNumeric:
			numeric++
		case en.kind == model.KindOnOff:
			onoff++
		case model.Domain(en.entityID) == "climate":
			climate += 2
		}
	}
	fixed := climate*int(month/sample) + onoff*resendsPerMonth + healthPerMonth
	return numeric*int(month/sample) + fixed, numeric*int(month/max(gap, time.Second)) + fixed
}
