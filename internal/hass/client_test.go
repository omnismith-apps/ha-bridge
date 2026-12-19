package hass_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omnismith-apps/ha-bridge/internal/hass"
	"github.com/omnismith-apps/ha-bridge/internal/hass/hasstest"
)

const token = "test-token"

func newServer(t *testing.T) *hasstest.Server {
	t.Helper()
	srv := hasstest.New(hasstest.LoadSnapshot(t, "../../testdata/snapshot.json"), token)
	t.Cleanup(srv.Close)
	return srv
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// start runs a client against base and returns its events and the error of Run.
func start(t *testing.T, base, tok string) (*hass.Client, <-chan hass.Event, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := hass.Dial(ctx, base, tok, quiet())
	hass.SetTiming(c, 5*time.Millisecond, 20*time.Millisecond, time.Hour, time.Second)
	events := make(chan hass.Event, 64)
	errc := make(chan error, 1)
	go func() { errc <- c.Run(ctx, events) }()
	return c, events, errc
}

func next(t *testing.T, events <-chan hass.Event) hass.Event {
	t.Helper()
	select {
	case ev := <-events:
		return ev
	case <-time.After(5 * time.Second):
		t.Fatal("no event within 5 seconds")
		return hass.Event{}
	}
}

func expect(t *testing.T, events <-chan hass.Event, typ string) hass.Event {
	t.Helper()
	ev := next(t, events)
	if ev.Type != typ {
		t.Fatalf("event type = %q, want %q", ev.Type, typ)
	}
	return ev
}

func TestClient_AuthAndSnapshot(t *testing.T) {
	srv := newServer(t)
	c, events, _ := start(t, srv.URL, token)
	expect(t, events, hass.EventReconnected)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snap, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := hasstest.LoadSnapshot(t, "../../testdata/snapshot.json")
	if len(snap.Areas) != 2 || len(snap.Devices) != 5 || len(snap.Entities) != len(want.Entities) || len(snap.States) != len(want.States) {
		t.Fatalf("snapshot sizes: %d areas, %d devices, %d entities, %d states", len(snap.Areas), len(snap.Devices), len(snap.Entities), len(snap.States))
	}
	if snap.Config.LocationName != "Test Home" || snap.Config.Version != "2026.8.3" {
		t.Errorf("config = %+v", snap.Config)
	}
	var found bool
	for _, st := range snap.States {
		if st.EntityID == "sensor.kitchen_temperature" {
			found = true
			if st.State != "21.5" || st.Attributes["unit_of_measurement"] != "°C" || st.LastChanged.IsZero() {
				t.Errorf("state = %+v", st)
			}
		}
	}
	if !found {
		t.Error("sensor.kitchen_temperature is not in the snapshot")
	}
	for _, e := range snap.Entities {
		if e.EntityID == "sensor.kitchen_old_temperature" && e.DisabledBy != "user" {
			t.Errorf("disabled_by = %q", e.DisabledBy)
		}
		if e.EntityID == "binary_sensor.hall_motion" && e.DeviceID != "" {
			t.Errorf("a null device id must read as an empty string, got %q", e.DeviceID)
		}
	}
}

func TestClient_SnapshotWithoutConnection(t *testing.T) {
	c := hass.Dial(context.Background(), "http://127.0.0.1:1", token, quiet())
	if _, err := c.Snapshot(context.Background()); !errors.Is(err, hass.ErrNotConnected) {
		t.Fatalf("error = %v, want ErrNotConnected", err)
	}
}

func TestClient_RejectsInvalidToken(t *testing.T) {
	srv := newServer(t)
	_, events, errc := start(t, srv.URL, "wrong-token")
	select {
	case err := <-errc:
		if !errors.Is(err, hass.ErrAuth) {
			t.Fatalf("error = %v, want ErrAuth", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after an invalid token")
	}
	if got := len(srv.Paths()); got != 1 {
		t.Errorf("the client connected %d times, want 1 (no retry)", got)
	}
	select {
	case ev := <-events:
		t.Errorf("unexpected event %+v", ev)
	default:
	}
}

func TestClient_DeliversStateChanged(t *testing.T) {
	srv := newServer(t)
	_, events, _ := start(t, srv.URL, token)
	expect(t, events, hass.EventReconnected)

	changed := time.Date(2026, 12, 19, 11, 0, 0, 500000000, time.UTC)
	srv.SetState(hass.State{EntityID: "sensor.kitchen_temperature", State: "21.7", LastChanged: changed,
		Attributes: map[string]any{"unit_of_measurement": "°C"}})
	ev := expect(t, events, hass.EventStateChanged)
	if ev.State == nil || ev.State.EntityID != "sensor.kitchen_temperature" {
		t.Fatalf("event = %+v", ev)
	}
	if ev.State.New == nil || ev.State.New.State != "21.7" || !ev.State.New.LastChanged.Equal(changed) {
		t.Errorf("new state = %+v", ev.State.New)
	}
	if ev.State.Old == nil || ev.State.Old.State != "21.5" {
		t.Errorf("old state = %+v", ev.State.Old)
	}

	// A new entity has no old state.
	srv.SetState(hass.State{EntityID: "sensor.brand_new", State: "1"})
	ev = expect(t, events, hass.EventStateChanged)
	if ev.State.Old != nil || ev.State.New == nil {
		t.Errorf("new entity: old = %+v, new = %+v", ev.State.Old, ev.State.New)
	}
}

func TestClient_ChangeKeepsTheAttributes(t *testing.T) {
	srv := newServer(t)
	_, events, _ := start(t, srv.URL, token)
	expect(t, events, hass.EventReconnected)
	srv.Change("sensor.kitchen_temperature", "23.0", time.Time{})
	ev := expect(t, events, hass.EventStateChanged)
	if ev.State.New.State != "23.0" || ev.State.New.Attributes["friendly_name"] != "Kitchen Temperature" || ev.State.New.LastChanged.IsZero() {
		t.Fatalf("new state = %+v", ev.State.New)
	}
}

func TestClient_DeliversRegistryUpdated(t *testing.T) {
	srv := newServer(t)
	_, events, _ := start(t, srv.URL, token)
	expect(t, events, hass.EventReconnected)
	for _, typ := range []string{"area_registry_updated", "device_registry_updated", "entity_registry_updated"} {
		srv.Emit(hasstest.Event{Type: typ, Data: map[string]any{"action": "update"}})
		ev := expect(t, events, hass.EventRegistryUpdated)
		if ev.State != nil {
			t.Errorf("%s: unexpected state in %+v", typ, ev)
		}
	}
}

func TestClient_IgnoresEventsItDidNotSubscribeTo(t *testing.T) {
	srv := newServer(t)
	_, events, _ := start(t, srv.URL, token)
	expect(t, events, hass.EventReconnected)
	srv.Emit(hasstest.Event{Type: "call_service", Data: map[string]any{}})
	srv.SetState(hass.State{EntityID: "sensor.after", State: "1"})
	ev := expect(t, events, hass.EventStateChanged)
	if ev.State.EntityID != "sensor.after" {
		t.Fatalf("event = %+v", ev)
	}
}

func TestClient_ReconnectsAndResubscribes(t *testing.T) {
	srv := newServer(t)
	c, events, _ := start(t, srv.URL, token)
	expect(t, events, hass.EventReconnected)

	srv.DropConnections()
	expect(t, events, hass.EventReconnected)

	srv.SetState(hass.State{EntityID: "sensor.kitchen_temperature", State: "22.0"})
	ev := expect(t, events, hass.EventStateChanged)
	if ev.State.New.State != "22.0" {
		t.Errorf("state after reconnect = %+v", ev.State.New)
	}
	// The new connection answers commands.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snap, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, st := range snap.States {
		if st.EntityID == "sensor.kitchen_temperature" && st.State != "22.0" {
			t.Errorf("snapshot after reconnect has state %q", st.State)
		}
	}
	if got := len(srv.Paths()); got != 2 {
		t.Errorf("connections = %d, want 2", got)
	}
}

// A consumer that waits for a snapshot must not block the client: events pile up while it waits.
func TestClient_SnapshotWorksWhileEventsAreNotRead(t *testing.T) {
	srv := newServer(t)
	events := make(chan hass.Event) // nobody reads it
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := hass.Dial(ctx, srv.URL, token, quiet())
	go func() { _ = c.Run(ctx, events) }()
	deadline := time.Now().Add(5 * time.Second)
	for srv.Connections() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no connection")
		}
		time.Sleep(time.Millisecond)
	}
	// Wait until the client is ready, then flood it with events.
	time.Sleep(50 * time.Millisecond)
	for i := range 50 {
		srv.SetState(hass.State{EntityID: "sensor.kitchen_temperature", State: strings.Repeat("1", i%3+1)})
	}
	sctx, scancel := context.WithTimeout(ctx, 5*time.Second)
	defer scancel()
	if _, err := c.Snapshot(sctx); err != nil {
		t.Fatalf("Snapshot while the events are not read: %v", err)
	}
}

func TestClient_PingsKeepAHealthyConnectionOpen(t *testing.T) {
	srv := newServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := hass.Dial(ctx, srv.URL, token, quiet())
	// A short ping interval keeps the connection alive: the server answers.
	hass.SetTiming(c, 5*time.Millisecond, 20*time.Millisecond, 10*time.Millisecond, time.Second)
	events := make(chan hass.Event, 8)
	go func() { _ = c.Run(ctx, events) }()
	expect(t, events, hass.EventReconnected)
	time.Sleep(100 * time.Millisecond)
	if got := len(srv.Paths()); got != 1 {
		t.Errorf("connections = %d, want 1: pings must keep a healthy connection open", got)
	}
}

func TestClient_AddonPathAndStandalonePath(t *testing.T) {
	srv := newServer(t)
	_, events, _ := start(t, srv.URL+"/core", token)
	expect(t, events, hass.EventReconnected)
	_, events2, _ := start(t, srv.URL, token)
	expect(t, events2, hass.EventReconnected)
	_, events3, _ := start(t, srv.URL+"/", token)
	expect(t, events3, hass.EventReconnected)
	got := srv.Paths()
	if len(got) != 3 || got[0] != "/core/websocket" || got[1] != "/api/websocket" || got[2] != "/api/websocket" {
		t.Fatalf("paths = %v", got)
	}
}

func TestWebsocketURL(t *testing.T) {
	cases := map[string]string{
		"http://supervisor/core":              "ws://supervisor/core/websocket",
		"http://homeassistant.local:8123":     "ws://homeassistant.local:8123/api/websocket",
		"https://ha.example.test":             "wss://ha.example.test/api/websocket",
		"https://ha.example.test/":            "wss://ha.example.test/api/websocket",
		"http://192.168.1.10:8123/":           "ws://192.168.1.10:8123/api/websocket",
		"https://proxy.example.test/ha/core/": "wss://proxy.example.test/ha/core/websocket",
	}
	for in, want := range cases {
		got, err := hass.WebsocketURL(in)
		if err != nil || got != want {
			t.Errorf("%s: got %q, %v, want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "ftp://x", "not a url", "http://"} {
		if _, err := hass.WebsocketURL(bad); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}

func TestClient_BadAddressStopsRun(t *testing.T) {
	c := hass.Dial(context.Background(), "ftp://x", token, quiet())
	if err := c.Run(context.Background(), make(chan hass.Event)); err == nil {
		t.Fatal("want an error")
	}
}

func TestClient_BackoffDoublesWithJitterAndCaps(t *testing.T) {
	c := hass.Dial(context.Background(), "http://x", token, quiet())
	steps := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60, 60}
	for attempt, base := range steps {
		want := base * time.Second
		for range 50 {
			d := hass.Delay(c, attempt)
			if d < want*8/10 || d > want*12/10 {
				t.Fatalf("attempt %d: delay %v is outside 20 percent of %v", attempt, d, want)
			}
		}
	}
}

func TestClient_StopsWhenContextEnds(t *testing.T) {
	srv := newServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	c := hass.Dial(ctx, srv.URL, token, quiet())
	events := make(chan hass.Event, 8)
	errc := make(chan error, 1)
	go func() { errc <- c.Run(ctx, events) }()
	expect(t, events, hass.EventReconnected)
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestClient_KeepsTryingWhenTheServerIsDown(t *testing.T) {
	srv := newServer(t)
	url := srv.URL
	srv.Close() // the address is dead for now
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := hass.Dial(ctx, url, token, quiet())
	hass.SetTiming(c, 2*time.Millisecond, 5*time.Millisecond, time.Hour, time.Second)
	events := make(chan hass.Event, 8)
	errc := make(chan error, 1)
	go func() { errc <- c.Run(ctx, events) }()
	select {
	case ev := <-events:
		t.Fatalf("unexpected event %+v from a dead server", ev)
	case err := <-errc:
		t.Fatalf("Run stopped on a connection error: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
}
