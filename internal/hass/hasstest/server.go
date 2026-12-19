// Package hasstest is a fake Home Assistant server for tests. It speaks the
// part of the WebSocket API that ha-bridge uses, on the paths /api/websocket
// and /core/websocket.
package hasstest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/omnismith-apps/ha-bridge/internal/hass"
)

// Event is an event that a test sends with Server.Emit.
type Event struct {
	// Type is the event type, for example "device_registry_updated".
	Type string
	// Data is the data of the event. It can be nil.
	Data any
}

// Server is the fake Home Assistant.
type Server struct {
	*httptest.Server
	token string

	mu    sync.Mutex
	snap  hass.Snapshot
	conns map[*serverConn]struct{}
	paths []string
}

type serverConn struct {
	ws   *websocket.Conn
	subs map[string]int // event type to subscription id, guarded by Server.mu
}

// New starts a fake server. It accepts only token.
func New(snap hass.Snapshot, token string) *Server {
	s := &Server{token: token, snap: snap, conns: map[*serverConn]struct{}{}}
	s.Server = httptest.NewServer(http.HandlerFunc(s.handle))
	return s
}

// LoadSnapshot reads a snapshot from a JSON file.
func LoadSnapshot(t testing.TB, path string) hass.Snapshot {
	t.Helper()
	raw, err := os.ReadFile(path) //nolint:gosec // a test file
	if err != nil {
		t.Fatal(err)
	}
	var snap hass.Snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return snap
}

// Close drops every connection and stops the server.
func (s *Server) Close() {
	s.DropConnections()
	s.Server.Close()
}

// Paths returns the request path of every connection that a client opened, in order.
func (s *Server) Paths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.paths...)
}

// Connections returns the number of live, authenticated connections.
func (s *Server) Connections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// DropConnections closes every connection without a closing handshake.
func (s *Server) DropConnections() {
	s.mu.Lock()
	var all []*serverConn
	for c := range s.conns {
		all = append(all, c)
	}
	s.mu.Unlock()
	for _, c := range all {
		_ = c.ws.CloseNow()
	}
}

// UpdateSnapshot changes the snapshot that the server answers with.
func (s *Server) UpdateSnapshot(change func(*hass.Snapshot)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(&s.snap)
}

// SetState replaces the state of an entity, or adds it, and sends a
// state_changed event. A zero LastChanged becomes the current time.
func (s *Server) SetState(st hass.State) {
	if st.LastChanged.IsZero() {
		st.LastChanged = time.Now().UTC()
	}
	if st.LastUpdated.IsZero() {
		st.LastUpdated = st.LastChanged
	}
	s.mu.Lock()
	var old *hass.State
	found := false
	for i := range s.snap.States {
		if s.snap.States[i].EntityID == st.EntityID {
			prev := s.snap.States[i]
			old = &prev
			s.snap.States[i] = st
			found = true
		}
	}
	if !found {
		s.snap.States = append(s.snap.States, st)
	}
	s.mu.Unlock()
	s.Emit(Event{Type: "state_changed", Data: map[string]any{
		"entity_id": st.EntityID, "old_state": old, "new_state": st,
	}})
}

// Change sets a new state value for an entity that exists. It keeps the
// attributes, like Home Assistant does when only the value changes. A zero
// changed time becomes the current time. It panics for an unknown entity,
// because that is a mistake in the test.
func (s *Server) Change(entityID, state string, changed time.Time) {
	s.mu.Lock()
	var st hass.State
	found := false
	for _, cur := range s.snap.States {
		if cur.EntityID == entityID {
			st, found = cur, true
		}
	}
	s.mu.Unlock()
	if !found {
		panic("hasstest: no state for " + entityID)
	}
	st.State, st.LastChanged, st.LastUpdated = state, changed, time.Time{}
	s.SetState(st)
}

// Emit sends an event to each connection that subscribed to its type.
func (s *Server) Emit(ev Event) {
	s.mu.Lock()
	type target struct {
		c  *serverConn
		id int
	}
	var targets []target
	for c := range s.conns {
		if id, ok := c.subs[ev.Type]; ok {
			targets = append(targets, target{c, id})
		}
	}
	s.mu.Unlock()
	for _, t := range targets {
		msg := map[string]any{"id": t.id, "type": "event", "event": map[string]any{
			"event_type": ev.Type, "data": ev.Data, "origin": "LOCAL", "time_fired": time.Now().UTC(),
		}}
		_ = writeJSON(context.Background(), t.c.ws, msg)
	}
}

func writeJSON(ctx context.Context, ws *websocket.Conn, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return ws.Write(ctx, websocket.MessageText, data)
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/api/websocket" && r.URL.Path != "/core/websocket" {
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	s.paths = append(s.paths, r.URL.Path)
	s.mu.Unlock()
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = ws.CloseNow() }()
	ctx := r.Context()

	if err := writeJSON(ctx, ws, map[string]any{"type": "auth_required", "ha_version": "test"}); err != nil {
		return
	}
	_, data, err := ws.Read(ctx)
	if err != nil {
		return
	}
	var auth struct {
		Type        string `json:"type"`
		AccessToken string `json:"access_token"`
	}
	if json.Unmarshal(data, &auth) != nil || auth.Type != "auth" || auth.AccessToken != s.token {
		_ = writeJSON(ctx, ws, map[string]any{"type": "auth_invalid", "message": "Invalid access token or password"})
		return
	}
	if err := writeJSON(ctx, ws, map[string]any{"type": "auth_ok", "ha_version": "test"}); err != nil {
		return
	}

	c := &serverConn{ws: ws, subs: map[string]int{}}
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}()

	for {
		_, data, err := ws.Read(ctx)
		if err != nil {
			return
		}
		var cmd struct {
			ID        int    `json:"id"`
			Type      string `json:"type"`
			EventType string `json:"event_type"`
		}
		if json.Unmarshal(data, &cmd) != nil {
			return
		}
		result, ok := s.answer(c, cmd.ID, cmd.Type, cmd.EventType)
		reply := map[string]any{"id": cmd.ID, "type": "result", "success": ok}
		if ok {
			reply["result"] = result
		} else {
			reply["error"] = map[string]any{"code": "unknown_command", "message": fmt.Sprintf("Unknown command %q.", cmd.Type)}
		}
		if err := writeJSON(ctx, ws, reply); err != nil {
			return
		}
	}
}

// answer returns the result of one command. It returns false for an unknown command.
func (s *Server) answer(c *serverConn, id int, command, eventType string) (json.RawMessage, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var result any
	switch command {
	case "subscribe_events":
		c.subs[eventType] = id
	case "get_config":
		result = s.snap.Config
	case "config/area_registry/list":
		result = nonNil(s.snap.Areas)
	case "config/device_registry/list":
		result = nonNil(s.snap.Devices)
	case "config/entity_registry/list":
		result = nonNil(s.snap.Entities)
	case "get_states":
		result = nonNil(s.snap.States)
	default:
		return nil, false
	}
	// Encode under the lock: SetState changes the snapshot in place.
	raw, err := json.Marshal(result)
	if err != nil {
		return nil, false
	}
	return raw, true
}

// nonNil makes sure that an empty list is encoded as [] and not as null.
func nonNil[T any](in []T) []T {
	if in == nil {
		return []T{}
	}
	return in
}
