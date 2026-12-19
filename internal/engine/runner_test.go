package engine_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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

const haToken = "ha-test-token"

// system is a whole ha-bridge against a fake Home Assistant and a fake Omnismith.
type system struct {
	t    *testing.T
	ha   *hasstest.Server
	omni *omnitest.Server
	c    *omni.Client
	q    *queue.Queue
	ids  publish.IDs
	snap hass.Snapshot

	// flusher replaces the publisher when it is set.
	flusher engine.Flusher
	// ready is the gate of the flush. When it is nil, the flush is always allowed.
	ready func() bool
	eng   *engine.Engine

	queuePath string

	// outage makes every request to Omnismith fail with a 503, without a network round trip.
	outage atomic.Bool

	cancel context.CancelFunc
	done   chan error
}

// outageTransport answers 503 while the outage flag is set.
type outageTransport struct{ s *system }

func (o outageTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if !o.s.outage.Load() {
		return http.DefaultTransport.RoundTrip(r)
	}
	if r.Body != nil {
		_ = r.Body.Close()
	}
	body := `{"title":"Service Unavailable","status":503,"detail":"simulated outage"}`
	return &http.Response{
		StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable", Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r,
	}, nil
}

// fastTiming runs every timer in milliseconds.
func fastTiming() engine.Timing {
	return engine.Timing{
		Resend: 40 * time.Millisecond, Unavailable: 10 * time.Millisecond, Heartbeat: 30 * time.Millisecond,
		Debounce: 10 * time.Millisecond, FlushAfterSync: 5 * time.Millisecond, Pause: 300 * time.Millisecond,
		SyncRetry: 20 * time.Millisecond, FlushMore: 5 * time.Millisecond, Recheck: 20 * time.Millisecond,
	}
}

func newSystem(t *testing.T, queuePath string) *system {
	t.Helper()
	s := &system{t: t, snap: snapshot(t)}
	s.ha = hasstest.New(s.snap, haToken)
	t.Cleanup(s.ha.Close)
	s.omni = omnitest.New()
	t.Cleanup(s.omni.Close)
	// No retries: a fault must reach the publisher at once.
	c, err := omni.New(omni.Settings{BaseURL: s.omni.URL, Token: omnitest.Token, ProjectID: omnitest.ProjectID, Logger: quiet(), Transport: outageTransport{s}})
	if err != nil {
		t.Fatal(err)
	}
	s.c = c
	cur, err := c.ReadSchema(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := schema.Apply(context.Background(), c, catalog.Desired(), cur, quiet()); err != nil {
		t.Fatal(err)
	}
	if queuePath == "" {
		queuePath = filepath.Join(t.TempDir(), "queue.db")
	}
	s.queuePath = queuePath
	s.q, err = queue.Open(queuePath, 100000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.q.Close() })
	s.ids, err = publish.NewStoredIDs(s.q)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// start runs the runner in the background with the default selection.
func (s *system) start(haURL, token string) { s.startWith(haURL, token, selection.Rules{}) }

// startWith runs the runner in the background.
func (s *system) startWith(haURL, token string, rules selection.Rules) {
	s.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.t.Cleanup(cancel)
	client := hass.Dial(ctx, haURL, token, quiet())
	eng := engine.New(engine.Options{SiteID: siteID, AddonVersion: "0.1.0", Rules: rules, Queue: s.q, IDs: s.ids, Reader: s.c, Memory: s.q, Log: quiet()})
	s.eng = eng
	s.done = make(chan error, 1)
	var flusher engine.Flusher = publish.New(s.q, s.c, s.ids, quiet())
	if s.flusher != nil {
		flusher = s.flusher
	}
	go func() {
		s.done <- engine.Run(ctx, engine.RunnerOptions{
			Engine: eng, Client: client, Publisher: flusher, Queue: s.q, Ready: s.ready,
			SampleInterval: 25 * time.Millisecond, FlushInterval: 15 * time.Millisecond, Timing: fastTiming(), Log: quiet(),
		})
	}()
}

// restart stops the runner and starts a new one on the same queue file, like a restart of the add-on.
func (s *system) restart() {
	s.t.Helper()
	if err := s.stop(); err != nil {
		s.t.Fatal(err)
	}
	if err := s.q.Close(); err != nil {
		s.t.Fatal(err)
	}
	q, err := queue.Open(s.queuePath, 100000)
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = q.Close() })
	s.q = q
	if s.ids, err = publish.NewStoredIDs(q); err != nil {
		s.t.Fatal(err)
	}
	s.start(s.ha.URL, haToken)
}

func (s *system) stop() error {
	s.t.Helper()
	s.cancel()
	select {
	case err := <-s.done:
		return err
	case <-time.After(5 * time.Second):
		s.t.Fatal("the runner did not stop")
		return nil
	}
}

func (s *system) waitFor(what string, cond func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			s.t.Fatalf("timeout: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// entities returns the records of the fake Omnismith. The Values map of each record is a copy.
// The map of omnitest is the live map of the server, so a test must not read it while the add-on writes.
func (s *system) entities() []omnitest.EntitySnapshot {
	all := s.omni.Entities()
	for i := range all {
		all[i].Values = s.omni.EntityValues(all[i].ID)
	}
	return all
}

func (s *system) entityByKey(key string) *omnitest.EntitySnapshot {
	for _, e := range s.entities() {
		if e.ExternalKey == key {
			return &e
		}
	}
	return nil
}

func TestRunner_StartupSyncsAndFlushes(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	s.waitFor("the site record", func() bool { return s.entityByKey(siteID) != nil })
	s.waitFor("19 records", func() bool { return len(s.omni.Entities()) == 19 })
	site := s.entityByKey(siteID)
	if site.TemplateSlug != catalog.TemplateSite || site.Values[catalog.AttrName] != "Test Home" {
		t.Errorf("site = %+v", site)
	}
	kitchen := s.entityByKey(entityKey(t, s.snap, "sensor.kitchen_temperature"))
	if kitchen == nil || kitchen.Values[catalog.AttrSiteRef] != site.ID {
		t.Errorf("the kitchen record must point to the site: %+v", kitchen)
	}
	if err := s.stop(); err != nil {
		t.Fatalf("a stop on request is not an error: %v", err)
	}
}

func TestRunner_SamplesNumericValuesAndSendsOnOffChanges(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	kitchenKey := entityKey(t, s.snap, "sensor.kitchen_temperature")
	motionKey := entityKey(t, s.snap, "binary_sensor.garage_motion")
	s.waitFor("records", func() bool { return s.entityByKey(kitchenKey) != nil && s.entityByKey(motionKey) != nil })

	s.waitFor("a sample", func() bool {
		return len(s.omni.EntityMetrics(s.entityByKey(kitchenKey).ID)[catalog.AttrValue]) > 0
	})
	if got := s.omni.EntityMetrics(s.entityByKey(kitchenKey).ID)[catalog.AttrValue][0].Value; got != "21.5" {
		t.Errorf("sample = %q", got)
	}
	changed := time.Now().UTC().Truncate(time.Microsecond)
	s.ha.Change("binary_sensor.garage_motion", "on", changed)
	s.waitFor("a point for the change", func() bool {
		for _, o := range s.omni.EntityMetrics(s.entityByKey(motionKey).ID)[catalog.AttrValue] {
			if o.Value == "1" {
				ts, err := time.Parse(time.RFC3339Nano, o.UpdatedAt)
				return err == nil && ts.Equal(changed)
			}
		}
		return false
	})
	_ = s.stop()
}

func TestRunner_RegistryChangeUpdatesTheRecords(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	deviceKey := siteID + ":dev_garage_motion"
	s.waitFor("the device record", func() bool { return s.entityByKey(deviceKey) != nil })
	s.omni.ResetRequests()

	s.ha.UpdateSnapshot(func(sn *hass.Snapshot) {
		for i := range sn.Devices {
			if sn.Devices[i].ID == "dev_garage_motion" {
				sn.Devices[i].NameByUser = "Garage Door Motion"
			}
		}
	})
	s.ha.Emit(hasstest.Event{Type: "device_registry_updated", Data: map[string]any{"action": "update"}})
	s.waitFor("the new name", func() bool {
		d := s.entityByKey(deviceKey)
		return d != nil && s.omni.EntityValues(d.ID)[catalog.AttrName] == "Garage Door Motion"
	})
	if got := len(s.omni.Entities()); got != 19 {
		t.Errorf("records = %d, want 19: no duplicates", got)
	}
	_ = s.stop()
}

func TestRunner_HomeAssistantRestartDoesNotWriteRecordsAgain(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	s.waitFor("19 records", func() bool { return len(s.omni.Entities()) == 19 })
	s.waitFor("an empty queue", func() bool { return s.q.Len() == 0 })
	time.Sleep(100 * time.Millisecond)
	s.omni.ResetRequests()

	s.ha.DropConnections()
	s.waitFor("a new connection", func() bool { return len(s.ha.Paths()) >= 2 && s.ha.Connections() == 1 })
	time.Sleep(150 * time.Millisecond)
	for _, r := range s.omni.Requests() {
		if r.Method == "PUT" || (r.Method == "POST" && r.Path == "/entities/batch") {
			t.Fatalf("a reconnect wrote records: %s %s", r.Method, r.Path)
		}
	}
	if got := len(s.omni.Entities()); got != 19 {
		t.Errorf("records = %d", got)
	}
	_ = s.stop()
}

func TestRunner_StopsOnAnInvalidHomeAssistantToken(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, "wrong")
	select {
	case err := <-s.done:
		if !errors.Is(err, hass.ErrAuth) {
			t.Fatalf("error = %v, want ErrAuth", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the runner did not stop")
	}
}

func TestRunner_SendsAHeartbeatAfterAFlushThatWorked(t *testing.T) {
	s := newSystem(t, "")
	s.start(s.ha.URL, haToken)
	s.waitFor("a heartbeat", func() bool {
		site := s.entityByKey(siteID)
		if site == nil {
			return false
		}
		for _, w := range s.omni.EntityHistory(site.ID) {
			if w.Slug == catalog.AttrLastSeenAt {
				return true
			}
		}
		return false
	})
	_ = s.stop()
}

func TestRunner_NoHeartbeatWhileOmnismithFails(t *testing.T) {
	s := newSystem(t, "")
	// Every batch fails with 503: the flush fails and the site never becomes known.
	s.omni.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/batch", Status: 503, Times: 100000})
	s.start(s.ha.URL, haToken)
	time.Sleep(400 * time.Millisecond) // many heartbeat intervals
	items, err := s.q.Peek(100000)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) == 0 {
		t.Fatal("the writes must wait in the queue")
	}
	for _, it := range items {
		if it.Kind == queue.KindState && it.Template == catalog.TemplateSite {
			t.Fatalf("a heartbeat was queued while Omnismith fails: %+v", it)
		}
	}
	_ = s.stop()
}

func TestRunner_PausesAfterAQuotaError(t *testing.T) {
	s := newSystem(t, "")
	s.omni.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/batch", Status: 402})
	s.start(s.ha.URL, haToken)
	s.waitFor("the 402 request", func() bool {
		for _, r := range s.omni.Requests() {
			if r.Method == "POST" && r.Path == "/entities/batch" {
				return true
			}
		}
		return false
	})
	// The pause is 300 ms. Within 150 ms no other flush may come.
	s.omni.ResetRequests()
	time.Sleep(150 * time.Millisecond)
	for _, r := range s.omni.Requests() {
		if r.Method != "GET" {
			t.Fatalf("a request during the pause: %s %s", r.Method, r.Path)
		}
	}
	s.waitFor("the records after the pause", func() bool { return s.entityByKey(siteID) != nil })
	_ = s.stop()
}

func TestRunner_QueueSurvivesARestartOfTheAddon(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	s := newSystem(t, path)
	s.omni.FailNext(omnitest.Fault{Method: "POST", PathPrefix: "/entities/batch", Status: 503, Times: 100000})
	s.start(s.ha.URL, haToken)
	s.waitFor("queued records", func() bool { return s.q.Len() >= 19 })
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	waiting := s.q.Len()
	_ = s.q.Close()

	// A new process opens the same file and the network is back.
	s2 := newSystem(t, path)
	s2.start(s.ha.URL, haToken)
	s2.waitFor("19 records", func() bool { return len(s2.omni.Entities()) == 19 })
	if waiting == 0 {
		t.Fatal("nothing waited")
	}
	_ = s2.stop()
}

// stubFlusher is a publisher that a test controls. It drains nothing.
type stubFlusher struct {
	mu    sync.Mutex
	calls []time.Time
	fn    func(call int) (publish.Stats, error)
}

func (f *stubFlusher) Flush(context.Context) (publish.Stats, error) {
	f.mu.Lock()
	f.calls = append(f.calls, time.Now())
	n := len(f.calls)
	f.mu.Unlock()
	return f.fn(n)
}

func (f *stubFlusher) times() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.calls...)
}

func TestRunner_FlushesAgainSoonWhileTheQueueHoldsMore(t *testing.T) {
	s := newSystem(t, "")
	f := &stubFlusher{fn: func(call int) (publish.Stats, error) { return publish.Stats{Sent: 1, Limited: call < 6}, nil }}
	s.flusher = f
	// The flush interval is long, so only the "more" timer can make the second call.
	s.start(s.ha.URL, haToken)
	s.waitFor("six flushes", func() bool { return len(f.times()) >= 6 })
	calls := f.times()
	if gap := calls[5].Sub(calls[0]); gap > 2*time.Second {
		t.Errorf("six flushes took %v", gap)
	}
	_ = s.stop()
}

func TestRunner_APauseWithoutAnErrorDoesNotStopTheRunner(t *testing.T) {
	s := newSystem(t, "")
	f := &stubFlusher{fn: func(call int) (publish.Stats, error) {
		if call == 1 {
			return publish.Stats{Paused: true}, nil // no error, although the publisher always gives one
		}
		return publish.Stats{}, nil
	}}
	s.flusher = f
	s.start(s.ha.URL, haToken)
	s.waitFor("the first flush", func() bool { return len(f.times()) >= 1 })
	s.waitFor("the flush after the pause", func() bool { return len(f.times()) >= 2 })
	calls := f.times()
	if gap := calls[1].Sub(calls[0]); gap < 250*time.Millisecond {
		t.Errorf("the second flush came after %v: the pause is 300 ms", gap)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
}

func TestRunner_ReportsAStalledQueueAndKeepsHeartbeatsBack(t *testing.T) {
	s := newSystem(t, "")
	heartbeats := func() int {
		items, _ := s.q.Peek(100000)
		var n int
		for _, it := range items {
			if it.Kind == queue.KindState && it.Template == catalog.TemplateSite && it.Attrs[catalog.AttrLastSeenAt] != "" {
				n++
			}
		}
		return n
	}
	var mu sync.Mutex
	seen := map[int]int{} // flush number: heartbeats in the queue when the flush starts
	f := &stubFlusher{fn: func(call int) (publish.Stats, error) {
		mu.Lock()
		seen[call] = heartbeats()
		mu.Unlock()
		if call <= 3 {
			return publish.Stats{Waiting: true, Stalled: call, StalledAt: "sensor.stuck"}, nil
		}
		return publish.Stats{}, nil
	}}
	s.flusher = f
	s.start(s.ha.URL, haToken)
	s.waitFor("a heartbeat", func() bool { return heartbeats() > 0 })
	s.waitFor("the stall in the last error", func() bool {
		items, _ := s.q.Peek(100000)
		for _, it := range items {
			if v := it.Attrs[catalog.AttrLastError]; it.Template == catalog.TemplateSite && v != "" {
				return strings.Contains(v, "queue stalled at sensor.stuck for 3 flushes")
			}
		}
		return false
	})
	mu.Lock()
	for call := 1; call <= 4; call++ {
		if seen[call] != 0 {
			t.Errorf("flush %d started with %d heartbeats in the queue: a stalled flush must keep the heartbeat back", call, seen[call])
		}
	}
	mu.Unlock()
	_ = s.stop()
}

func TestRunner_DoesNotFlushWhileTheSchemaIsNotReady(t *testing.T) {
	s := newSystem(t, "")
	var ready atomic.Bool
	s.ready = ready.Load
	s.omni.ResetRequests() // the setup of the test applied the schema
	s.start(s.ha.URL, haToken)
	// The runner works: it makes its sync and queues the records. It sends nothing.
	s.waitFor("the queued records", func() bool { return s.q.Len() >= 19 })
	time.Sleep(150 * time.Millisecond)
	for _, r := range s.omni.Requests() {
		if r.Method != "GET" {
			t.Fatalf("a write before the schema was ready: %s %s", r.Method, r.Path)
		}
	}
	ready.Store(true)
	s.waitFor("the records", func() bool { return len(s.omni.Entities()) == 19 })
	_ = s.stop()
}

func TestRunner_ReadsTheUncheckedRecordsAgainAfterTheFirstGoodFlush(t *testing.T) {
	s := newSystem(t, "")
	s.outage.Store(true)
	s.start(s.ha.URL, haToken)
	s.waitFor("the first sync", func() bool { return s.eng.SelectedCount() == 13 })
	if got := s.eng.Unchecked(); got != 19 {
		t.Fatalf("Unchecked = %d, want 19", got)
	}
	s.outage.Store(false)
	s.waitFor("the records", func() bool { return len(s.omni.Entities()) == 19 })
	s.waitFor("a recheck", func() bool { return s.eng.Unchecked() == 0 })
	if got := len(s.omni.Entities()); got != 19 {
		t.Errorf("records = %d, want 19: the recheck must not make duplicates", got)
	}
	_ = s.stop()
}
