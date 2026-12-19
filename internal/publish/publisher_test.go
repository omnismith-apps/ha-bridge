package publish_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/omnismith-apps/go-kit/omni"
	"github.com/omnismith-apps/go-kit/omni/omnitest"
	"github.com/omnismith-apps/go-kit/schema"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/publish"
	"github.com/omnismith-apps/ha-bridge/internal/queue"
)

const (
	tplEntity = catalog.TemplateEntity
	keyA      = "site:a"
	keyB      = "site:b"
	keyC      = "site:c"
)

var t0 = time.Date(2026, 12, 19, 10, 0, 0, 123456000, time.UTC)

type env struct {
	srv *omnitest.Server
	c   *omni.Client
	q   *queue.Queue
	ids publish.IDs
	p   *publish.Publisher
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newClient(t *testing.T, srv *omnitest.Server) *omni.Client {
	t.Helper()
	c, err := omni.New(omni.Settings{BaseURL: srv.URL, Token: omnitest.Token, ProjectID: omnitest.ProjectID, AppName: "ha-bridge-test", Logger: quiet()})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// newEnv starts a fake Omnismith with the ha-bridge schema applied.
func newEnv(t *testing.T) *env {
	t.Helper()
	srv := omnitest.New()
	t.Cleanup(srv.Close)
	c := newClient(t, srv)
	ctx := context.Background()
	cur, err := c.ReadSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := schema.Apply(ctx, c, catalog.Desired(), cur, quiet()); err != nil {
		t.Fatal(err)
	}
	q, err := queue.Open(filepath.Join(t.TempDir(), "queue.db"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })
	ids := publish.NewIDs()
	return &env{srv: srv, c: c, q: q, ids: ids, p: publish.New(q, c, ids, quiet())}
}

func (e *env) push(t *testing.T, items ...queue.Item) {
	t.Helper()
	for _, it := range items {
		if err := e.q.Push(it); err != nil {
			t.Fatal(err)
		}
	}
}

func record(key string) queue.Item {
	return queue.Item{Kind: queue.KindRecord, Template: tplEntity, Key: key, Label: "sensor." + key[len(key)-1:],
		Attrs: map[string]string{catalog.AttrName: "Entity " + key, catalog.AttrDomain: "sensor"}}
}

func points(key string, values ...string) queue.Item {
	it := queue.Item{Kind: queue.KindMetric, Template: tplEntity, Key: key}
	for i, v := range values {
		it.Metrics = append(it.Metrics, queue.Metric{Slug: catalog.AttrValue, Value: v, At: t0.Add(time.Duration(i) * time.Minute)})
	}
	return it
}

func (e *env) idOf(t *testing.T, key string) string {
	t.Helper()
	for _, en := range e.srv.Entities() {
		if en.ExternalKey == key {
			return en.ID
		}
	}
	return ""
}

func parse(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatalf("time %q: %v", s, err)
	}
	return ts
}

func values(obs []omnitest.Observation) []string {
	var out []string
	for _, o := range obs {
		out = append(out, o.Value)
	}
	return out
}

func TestPublisher_RecordThenMetrics(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA), points(keyA, "21.5", "21.75"))
	st, err := e.p.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Sent != 3 || st.Dropped != 0 || st.Paused {
		t.Errorf("stats = %+v", st)
	}
	if e.q.Len() != 0 {
		t.Errorf("queue holds %d items", e.q.Len())
	}
	id := e.idOf(t, keyA)
	if id == "" {
		t.Fatal("the record does not exist")
	}
	if got := e.srv.EntityValues(id)[catalog.AttrName]; got != "Entity "+keyA {
		t.Errorf("name = %v", got)
	}
	obs := e.srv.EntityMetrics(id)[catalog.AttrValue]
	if len(obs) != 2 || obs[0].Value != "21.5" || obs[1].Value != "21.75" {
		t.Fatalf("observations = %+v", obs)
	}
	if !parse(t, obs[0].UpdatedAt).Equal(t0) || !parse(t, obs[1].UpdatedAt).Equal(t0.Add(time.Minute)) {
		t.Errorf("timestamps = %q %q, want the times of the points", obs[0].UpdatedAt, obs[1].UpdatedAt)
	}
	if got, ok := e.ids.ID(tplEntity, keyA); !ok || got != id {
		t.Errorf("id cache = %q %v", got, ok)
	}
}

func TestPublisher_StateUpdateCarriesTime(t *testing.T) {
	e := newEnv(t)
	at := t0.Add(3 * time.Hour)
	e.push(t, record(keyA), queue.Item{Kind: queue.KindState, Template: tplEntity, Key: keyA, At: at,
		Attrs: map[string]string{catalog.AttrState: "heat"}, Bools: map[string]bool{catalog.AttrAvailable: false}})
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := e.idOf(t, keyA)
	var sawState, sawAvail bool
	for _, w := range e.srv.EntityHistory(id) {
		switch w.Slug {
		case catalog.AttrState:
			sawState = w.Value == "heat" && parse(t, w.UpdatedAt).Equal(at)
		case catalog.AttrAvailable:
			sawAvail = w.Value == false && parse(t, w.UpdatedAt).Equal(at)
		}
	}
	if !sawState || !sawAvail {
		t.Errorf("history = %+v", e.srv.EntityHistory(id))
	}
}

func TestPublisher_KeepsItemsOnTransientFailure(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := e.idOf(t, keyA)
	e.push(t, points(keyA, "1"), points(keyA, "2"), points(keyA, "3"))
	e.srv.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/" + id + "/metrics", Status: 503})
	st, err := e.p.Flush(context.Background())
	if err == nil {
		t.Fatal("Flush must return the error")
	}
	if st.Sent != 0 || st.Paused {
		t.Errorf("stats = %+v", st)
	}
	if e.q.Len() != 3 || e.q.Dropped() != 0 {
		t.Fatalf("queue Len = %d, Dropped = %d: a transient failure keeps every item", e.q.Len(), e.q.Dropped())
	}
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.q.Len() != 0 {
		t.Errorf("queue Len = %d", e.q.Len())
	}
	obs := e.srv.EntityMetrics(id)[catalog.AttrValue]
	if got := strings.Join(values(obs), ","); got != "1,2,3" {
		t.Fatalf("values = %s, want 1,2,3 in the original order", got)
	}
}

func TestPublisher_KeepsItemsOnNetworkFailure(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA), points(keyA, "1"))
	e.srv.Close() // the connection fails
	if _, err := e.p.Flush(context.Background()); err == nil {
		t.Fatal("Flush must return the network error")
	}
	if e.q.Len() != 2 || e.q.Dropped() != 0 {
		t.Fatalf("Len = %d, Dropped = %d", e.q.Len(), e.q.Dropped())
	}
}

func TestPublisher_KeepsItemsOnRateLimit(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	e.srv.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/batch", Status: 429})
	if _, err := e.p.Flush(context.Background()); err == nil {
		t.Fatal("want an error")
	}
	if e.q.Len() != 1 || e.q.Dropped() != 0 {
		t.Fatalf("Len = %d, Dropped = %d", e.q.Len(), e.q.Dropped())
	}
}

// A refused token or grant is not a fault of one item. The items stay.
func TestPublisher_KeepsItemsWhenTheTokenIsRefused(t *testing.T) {
	for _, status := range []int{401, 403} {
		e := newEnv(t)
		e.push(t, record(keyA))
		e.srv.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/batch", Status: status})
		_, err := e.p.Flush(context.Background())
		if err == nil {
			t.Fatalf("status %d: want an error", status)
		}
		if e.q.Len() != 1 || e.q.Dropped() != 0 {
			t.Fatalf("status %d: Len = %d, Dropped = %d", status, e.q.Len(), e.q.Dropped())
		}
	}
}

func TestPublisher_DropsRejectedItemAndContinues(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA), record(keyB), record(keyC), points(keyA, "1"), points(keyC, "3"))
	e.srv.FailBatchKey(keyB, 422)
	st, err := e.p.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Dropped != 1 || e.q.Dropped() != 1 {
		t.Fatalf("Stats.Dropped = %d, queue Dropped = %d, want 1", st.Dropped, e.q.Dropped())
	}
	if e.q.Len() != 0 {
		t.Fatalf("queue Len = %d", e.q.Len())
	}
	if e.idOf(t, keyB) != "" {
		t.Error("the refused record must not exist")
	}
	for _, k := range []string{keyA, keyC} {
		id := e.idOf(t, k)
		if id == "" {
			t.Fatalf("record %s is missing", k)
		}
		if len(e.srv.EntityMetrics(id)[catalog.AttrValue]) != 1 {
			t.Errorf("metrics of %s = %+v", k, e.srv.EntityMetrics(id))
		}
	}
}

// The points of a record that Omnismith refused cannot go anywhere. They must not block the queue.
func TestPublisher_DropsThePointsOfARefusedRecord(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyB), points(keyB, "1", "2"), record(keyA), points(keyA, "9"))
	e.srv.FailBatchKey(keyB, 422)
	st, err := e.p.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Dropped != 3 || e.q.Dropped() != 3 || e.q.Len() != 0 {
		t.Fatalf("Stats.Dropped = %d, queue Dropped = %d, Len = %d; want 3 (the record and 2 points)", st.Dropped, e.q.Dropped(), e.q.Len())
	}
	if id := e.idOf(t, keyA); id == "" || len(e.srv.EntityMetrics(id)[catalog.AttrValue]) != 1 {
		t.Error("the other record must get its point")
	}
	// A later record upsert for the same key works again.
	e.push(t, record(keyB), points(keyB, "5"))
	if st, err := e.p.Flush(context.Background()); err != nil || st.Dropped != 0 {
		t.Fatalf("second flush: %+v, %v", st, err)
	}
	if id := e.idOf(t, keyB); id == "" || len(e.srv.EntityMetrics(id)[catalog.AttrValue]) != 1 {
		t.Error("the record must work after a good upsert")
	}
}

func TestPublisher_DropsOnlyTheRejectedPointOfAMergedRequest(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	bad := points(keyA, "2")
	bad.Metrics[0].Slug = "ha_not_a_metric" // Omnismith answers 422
	e.push(t, points(keyA, "1"), bad, points(keyA, "3"))
	st, err := e.p.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Dropped != 1 || e.q.Dropped() != 1 || e.q.Len() != 0 {
		t.Fatalf("stats = %+v, queue Dropped = %d, Len = %d", st, e.q.Dropped(), e.q.Len())
	}
	obs := e.srv.EntityMetrics(e.idOf(t, keyA))[catalog.AttrValue]
	if got := strings.Join(values(obs), ","); got != "1,3" {
		t.Fatalf("values = %s, want 1,3", got)
	}
}

func TestPublisher_PausesOn402(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	e.srv.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/batch", Status: 402})
	st, err := e.p.Flush(context.Background())
	if !st.Paused {
		t.Fatalf("stats = %+v, want Paused", st)
	}
	if err == nil {
		t.Error("Flush must report the quota error")
	}
	if e.q.Len() != 1 || e.q.Dropped() != 0 {
		t.Fatalf("Len = %d, Dropped = %d: a quota error keeps the item", e.q.Len(), e.q.Dropped())
	}
	// After the pause, the same item goes through.
	st, err = e.p.Flush(context.Background())
	if err != nil || st.Paused || e.q.Len() != 0 {
		t.Fatalf("second flush: %+v, %v, Len %d", st, err, e.q.Len())
	}
}

func TestPublisher_PausesOn402OfAMetricRequest(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.push(t, points(keyA, "1"))
	e.srv.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/" + e.idOf(t, keyA) + "/metrics", Status: 402})
	st, _ := e.p.Flush(context.Background())
	if !st.Paused || e.q.Len() != 1 || e.q.Dropped() != 0 {
		t.Fatalf("stats = %+v, Len = %d, Dropped = %d", st, e.q.Len(), e.q.Dropped())
	}
}

func TestPublisher_WaitsForUnknownRecord(t *testing.T) {
	e := newEnv(t)
	e.push(t, points("site:never-created", "1"), record(keyA), points(keyA, "2"))
	e.srv.ResetRequests()
	st, err := e.p.Flush(context.Background())
	if err != nil {
		t.Fatalf("waiting for a record is not an error: %v", err)
	}
	if st.Sent != 0 || e.q.Len() != 3 || e.q.Dropped() != 0 {
		t.Fatalf("stats = %+v, Len = %d, Dropped = %d: the item and all after it must stay", st, e.q.Len(), e.q.Dropped())
	}
	for _, r := range e.srv.Requests() {
		if r.Method != "GET" {
			t.Errorf("a write was sent after the waiting item: %s %s", r.Method, r.Path)
		}
	}
	if e.idOf(t, keyA) != "" {
		t.Error("nothing after the waiting item may be sent")
	}
}

func TestPublisher_DropsItemsOfAMissingRecordAfterTheWaitLimit(t *testing.T) {
	e := newEnv(t)
	now := t0
	publish.SetClock(e.p, func() time.Time { return now })
	e.push(t, points("site:deleted", "1"), record(keyA), points(keyA, "2"))

	if _, err := e.p.Flush(context.Background()); err != nil || e.q.Len() != 3 {
		t.Fatalf("first flush: %v, Len = %d", err, e.q.Len())
	}
	now = now.Add(publish.MissingRecordWait - time.Second)
	if _, err := e.p.Flush(context.Background()); err != nil || e.q.Len() != 3 {
		t.Fatalf("before the limit: %v, Len = %d", err, e.q.Len())
	}
	now = now.Add(2 * time.Second)
	st, err := e.p.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Dropped != 1 || e.q.Dropped() != 1 || e.q.Len() != 0 {
		t.Fatalf("after the limit: stats = %+v, Dropped = %d, Len = %d", st, e.q.Dropped(), e.q.Len())
	}
	if id := e.idOf(t, keyA); id == "" || len(e.srv.EntityMetrics(id)[catalog.AttrValue]) != 1 {
		t.Error("the items after the dropped one must go through")
	}
}

func TestPublisher_FindsExistingRecordsByKeyAfterARestart(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	// A new process has an empty id cache.
	p2 := publish.New(e.q, e.c, publish.NewIDs(), quiet())
	e.push(t, points(keyA, "7"), queue.Item{Kind: queue.KindState, Template: tplEntity, Key: keyA, At: t0, Attrs: map[string]string{catalog.AttrState: "off"}})
	e.srv.ResetRequests()
	st, err := p2.Flush(context.Background())
	if err != nil || st.Sent != 2 || e.q.Len() != 0 {
		t.Fatalf("stats = %+v, err = %v, Len = %d", st, err, e.q.Len())
	}
	for _, r := range e.srv.Requests() {
		if r.Method == "PUT" || (r.Method == "POST" && r.Path == "/entities/batch") {
			t.Errorf("an upsert was sent for a record that exists: %s %s", r.Method, r.Path)
		}
	}
	if got := e.srv.EntityMetrics(e.idOf(t, keyA))[catalog.AttrValue]; len(got) != 1 {
		t.Errorf("observations = %+v", got)
	}
}

func TestPublisher_ForgetsADeletedRecord(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := e.idOf(t, keyA)
	e.srv.DeleteEntity(id)
	e.push(t, points(keyA, "1"))
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatalf("a deleted record is not a network error: %v", err)
	}
	if e.q.Len() != 1 {
		t.Fatalf("Len = %d: the item must stay until the limit", e.q.Len())
	}
	if _, ok := e.ids.ID(tplEntity, keyA); ok {
		t.Error("the cache must forget the id of a deleted record")
	}
}

func TestPublisher_SendsMoreThanOneStep(t *testing.T) {
	e := newEnv(t)
	for i := range 250 {
		e.push(t, record(fmt.Sprintf("site:%03d", i)))
	}
	st, err := e.p.Flush(context.Background())
	if err != nil || e.q.Len() != 0 || st.Sent != 250 {
		t.Fatalf("stats = %+v, err = %v, Len = %d", st, err, e.q.Len())
	}
	if got := len(e.srv.Entities()); got != 250 {
		t.Fatalf("records = %d", got)
	}
}

func TestPublisher_SendsRecordsInBatchesOfOneRequest(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA), record(keyB), record(keyC))
	e.srv.ResetRequests()
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	var batches int
	for _, r := range e.srv.Requests() {
		if r.Method == "POST" && r.Path == "/entities/batch" {
			batches++
		}
	}
	if batches != 1 {
		t.Errorf("batch requests = %d, want 1", batches)
	}
}

func TestPublisher_RunsMetricRequestsOfDifferentRecordsAtTheSameTime(t *testing.T) {
	e := newEnv(t)
	var recs []queue.Item
	var pts []queue.Item
	for i := range 8 {
		k := "site:r" + strings.Repeat("x", i)
		recs = append(recs, record(k))
		pts = append(pts, points(k, "1"))
	}
	e.push(t, recs...)
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.push(t, pts...)
	e.srv.IngestDelay = 50 * time.Millisecond
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := e.srv.MaxIngestInFlight(); got < 2 || got > 4 {
		t.Fatalf("most requests at the same time = %d, want 2 to 4", got)
	}
}

func TestPublisher_StopsWhenTheContextEnds(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.p.Flush(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if e.q.Len() != 1 {
		t.Fatal("the item must stay")
	}
}

func TestIDs(t *testing.T) {
	ids := publish.NewIDs()
	if _, ok := ids.ID("t", "k"); ok {
		t.Fatal("empty cache")
	}
	ids.SetID("t", "k", "id-1")
	if id, ok := ids.ID("t", "k"); !ok || id != "id-1" {
		t.Fatalf("got %q %v", id, ok)
	}
	if _, ok := ids.ID("other", "k"); ok {
		t.Fatal("the template is part of the key")
	}
	ids.SetID("t", "k", "")
	if _, ok := ids.ID("t", "k"); ok {
		t.Fatal("an empty id removes the entry")
	}
}

func siteRecord() queue.Item {
	return queue.Item{Kind: queue.KindRecord, Template: catalog.TemplateSite, Key: "site", Attrs: map[string]string{catalog.AttrName: "Test site"}}
}

func deviceRecord() queue.Item {
	return queue.Item{Kind: queue.KindRecord, Template: catalog.TemplateDevice, Key: "site:d1", Attrs: map[string]string{catalog.AttrName: "Device"},
		Refs: map[string]queue.Ref{catalog.AttrSiteRef: {Template: catalog.TemplateSite, Key: "site"}}}
}

func entityWithRefs(key string) queue.Item {
	it := record(key)
	it.Refs = map[string]queue.Ref{
		catalog.AttrSiteRef:   {Template: catalog.TemplateSite, Key: "site"},
		catalog.AttrDeviceRef: {Template: catalog.TemplateDevice, Key: "site:d1"},
	}
	return it
}

func TestPublisher_ReferencesPointToTheIDsOfTheRecords(t *testing.T) {
	e := newEnv(t)
	// The three records are new and sit next to each other in the queue.
	e.push(t, siteRecord(), deviceRecord(), entityWithRefs(keyA))
	st, err := e.p.Flush(context.Background())
	if err != nil || st.Sent != 3 || st.Dropped != 0 || e.q.Len() != 0 {
		t.Fatalf("stats = %+v, err = %v, Len = %d", st, err, e.q.Len())
	}
	siteID, deviceID, entityID := e.idOf(t, "site"), e.idOf(t, "site:d1"), e.idOf(t, keyA)
	if got := e.srv.EntityValues(deviceID)[catalog.AttrSiteRef]; got != siteID {
		t.Errorf("the device points to %v, want the site %s", got, siteID)
	}
	values := e.srv.EntityValues(entityID)
	if values[catalog.AttrSiteRef] != siteID || values[catalog.AttrDeviceRef] != deviceID {
		t.Errorf("the entity points to %v and %v, want %s and %s", values[catalog.AttrSiteRef], values[catalog.AttrDeviceRef], siteID, deviceID)
	}
}

func TestPublisher_ReferencesResolveByKeyAfterARestart(t *testing.T) {
	e := newEnv(t)
	e.push(t, siteRecord(), deviceRecord())
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	p2 := publish.New(e.q, e.c, publish.NewIDs(), quiet())
	e.push(t, entityWithRefs(keyA))
	if st, err := p2.Flush(context.Background()); err != nil || st.Sent != 1 {
		t.Fatalf("stats = %+v, err = %v", st, err)
	}
	values := e.srv.EntityValues(e.idOf(t, keyA))
	if values[catalog.AttrSiteRef] != e.idOf(t, "site") || values[catalog.AttrDeviceRef] != e.idOf(t, "site:d1") {
		t.Errorf("references = %v", values)
	}
}

// A reference to a record that does not exist must not stop the record from being written.
func TestPublisher_WritesTheRecordWithoutAReferenceThatCannotBeResolved(t *testing.T) {
	e := newEnv(t)
	e.push(t, entityWithRefs(keyA))
	st, err := e.p.Flush(context.Background())
	if err != nil || st.Sent != 1 || st.Dropped != 0 {
		t.Fatalf("stats = %+v, err = %v", st, err)
	}
	values := e.srv.EntityValues(e.idOf(t, keyA))
	if _, ok := values[catalog.AttrSiteRef]; ok {
		t.Errorf("unexpected reference in %v", values)
	}
	if values[catalog.AttrName] != "Entity "+keyA {
		t.Errorf("values = %v", values)
	}
}

func TestPublisher_BoundsOneFlushByItems(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	for i := range 30 {
		e.push(t, points(keyA, fmt.Sprint(i)))
	}
	publish.SetLimits(e.p, 10, 10, time.Hour)
	st, err := e.p.Flush(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !st.Limited || st.Waiting {
		t.Fatalf("stats = %+v, want Limited", st)
	}
	if e.q.Len() != 31-10 {
		t.Fatalf("Len = %d, want 21: one flush takes at most 10 items", e.q.Len())
	}
	flushes := 1
	for e.q.Len() > 0 {
		st, err = e.p.Flush(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		flushes++
		if flushes > 10 {
			t.Fatal("the flushes do not drain the queue")
		}
	}
	if st.Limited {
		t.Errorf("the last flush emptied the queue: %+v", st)
	}
	var want []string
	for i := range 30 {
		want = append(want, fmt.Sprint(i))
	}
	got := values(e.srv.EntityMetrics(e.idOf(t, keyA))[catalog.AttrValue])
	if !slices.Equal(got, want) {
		t.Fatalf("values = %v, want all points in order", got)
	}
}

func TestPublisher_BoundsOneFlushByTime(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	for i := range 5 {
		e.push(t, queue.Item{Kind: queue.KindState, Template: tplEntity, Key: keyA, At: t0.Add(time.Duration(i) * time.Second),
			Attrs: map[string]string{catalog.AttrState: fmt.Sprint(i)}})
	}
	// One item for each step, and a time limit that is over after the first step.
	publish.SetLimits(e.p, 1, 1000, time.Nanosecond)
	st, err := e.p.Flush(context.Background())
	if err != nil || !st.Limited || e.q.Len() != 5 {
		t.Fatalf("stats = %+v, err = %v, Len = %d: a flush ends when its time is over", st, err, e.q.Len())
	}
}

func TestPublisher_AFlushThatEmptiesTheQueueIsNotLimited(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA), points(keyA, "1"))
	publish.SetLimits(e.p, 10, 2, time.Hour)
	st, err := e.p.Flush(context.Background())
	if err != nil || st.Limited || e.q.Len() != 0 {
		t.Fatalf("stats = %+v, err = %v, Len = %d", st, err, e.q.Len())
	}
}

func TestPublisher_ReportsAWaitingQueueAndCountsTheStalledFlushes(t *testing.T) {
	e := newEnv(t)
	now := t0
	publish.SetClock(e.p, func() time.Time { return now })
	stuck := points("site:deleted", "1")
	stuck.Label = "sensor.deleted"
	e.push(t, stuck, record(keyA))

	for want := 1; want <= 3; want++ {
		st, err := e.p.Flush(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if !st.Waiting || st.Stalled != want || st.StalledAt != "sensor.deleted" {
			t.Fatalf("flush %d: stats = %+v", want, st)
		}
	}
	// When the wait limit is over, the item goes and the count starts again.
	now = now.Add(publish.MissingRecordWait + time.Second)
	st, err := e.p.Flush(context.Background())
	if err != nil || st.Waiting || st.Stalled != 0 || st.Dropped != 1 {
		t.Fatalf("after the wait limit: stats = %+v, err = %v", st, err)
	}
}

func TestPublisher_ADeletedRecordIsAStalledFlushNotAHealthyOne(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	if _, err := e.p.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	e.srv.DeleteEntity(e.idOf(t, keyA))
	e.push(t, points(keyA, "1"))
	st, err := e.p.Flush(context.Background()) // the 404 path
	if err != nil || !st.Waiting || st.Stalled != 1 {
		t.Fatalf("stats = %+v, err = %v: the 404 path must not look like a full success", st, err)
	}
}

func TestPublisher_CountsRepeated409AsAStall(t *testing.T) {
	e := newEnv(t)
	head := record(keyA)
	head.Label = "sensor.a"
	e.push(t, head)
	e.srv.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/batch", Status: 409, Times: 3})
	for want := 1; want <= 3; want++ {
		st, err := e.p.Flush(context.Background())
		if err == nil || st.Stalled != want || st.StalledAt != "sensor.a" {
			t.Fatalf("flush %d: stats = %+v, err = %v", want, st, err)
		}
	}
	st, err := e.p.Flush(context.Background())
	if err != nil || st.Stalled != 0 || e.q.Len() != 0 {
		t.Fatalf("after the fault: stats = %+v, err = %v", st, err)
	}
}

// A lost network or a busy server is an outage. It is not a stall of one item.
func TestPublisher_AnOutageIsNotAStall(t *testing.T) {
	e := newEnv(t)
	e.push(t, record(keyA))
	e.srv.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/batch", Status: 503, Times: 3})
	for range 3 {
		st, err := e.p.Flush(context.Background())
		if err == nil || st.Stalled != 0 || st.Waiting {
			t.Fatalf("stats = %+v, err = %v", st, err)
		}
	}
}

func TestStoredIDs_SurviveARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	q, err := queue.Open(path, 10)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := publish.NewStoredIDs(q)
	if err != nil {
		t.Fatal(err)
	}
	ids.SetID("t", "k1", "id-1")
	ids.SetID("t", "k2", "id-2")
	ids.SetID("t", "k2", "") // a removed id stays removed
	if id, ok := ids.ID("t", "k1"); !ok || id != "id-1" {
		t.Fatalf("got %q %v", id, ok)
	}
	_ = q.Close()

	q, err = queue.Open(path, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = q.Close() }()
	again, err := publish.NewStoredIDs(q)
	if err != nil {
		t.Fatal(err)
	}
	if id, ok := again.ID("t", "k1"); !ok || id != "id-1" {
		t.Fatalf("after a restart: %q %v", id, ok)
	}
	if _, ok := again.ID("t", "k2"); ok {
		t.Fatal("a removed id came back")
	}
}

// A start without a network needs no lookup of a record that the add-on knew before.
func TestPublisher_UsesStoredIDsWithoutALookup(t *testing.T) {
	e := newEnv(t)
	ids, err := publish.NewStoredIDs(e.q)
	if err != nil {
		t.Fatal(err)
	}
	p1 := publish.New(e.q, e.c, ids, quiet())
	e.push(t, record(keyA))
	if _, err := p1.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	ids2, err := publish.NewStoredIDs(e.q) // a new process
	if err != nil {
		t.Fatal(err)
	}
	p2 := publish.New(e.q, e.c, ids2, quiet())
	e.push(t, points(keyA, "5"))
	e.srv.ResetRequests()
	if st, err := p2.Flush(context.Background()); err != nil || st.Sent != 1 {
		t.Fatalf("stats = %+v, err = %v", st, err)
	}
	for _, r := range e.srv.Requests() {
		if r.Method == "GET" {
			t.Errorf("a lookup was sent: %s %s", r.Method, r.Path)
		}
	}
}
