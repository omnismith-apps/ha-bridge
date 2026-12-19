package hass

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// ErrAuth means that Home Assistant refused the access token. The client does not retry after it.
var ErrAuth = errors.New("home assistant refused the access token")

// ErrNotConnected means that the client has no live connection.
var ErrNotConnected = errors.New("not connected to home assistant")

// The Home Assistant events that the client subscribes to.
var (
	registryEvents = []string{"area_registry_updated", "device_registry_updated", "entity_registry_updated"}
	allEvents      = append([]string{"state_changed"}, registryEvents...)
)

const (
	// readLimit is the largest message that the client accepts. The answer to
	// get_states is the largest message.
	readLimit = 32 << 20
	// eventBuffer is the number of events that the client holds for a slow consumer.
	// When the buffer is full, the client drops the connection and the consumer reads everything again.
	eventBuffer = 4096

	handshakeTimeout = 15 * time.Second
	commandTimeout   = 60 * time.Second
)

// Client is a Home Assistant WebSocket client. It reads only. It never changes anything in Home Assistant.
type Client struct {
	wsURL  string
	urlErr error
	token  string
	log    *slog.Logger

	// The reconnect delay doubles from backoffBase up to backoffMax. Tests change them.
	backoffBase, backoffMax time.Duration
	// The client sends a WebSocket ping each pingInterval and drops the connection when no pong comes in pingTimeout.
	pingInterval, pingTimeout time.Duration

	mu  sync.Mutex
	cur *conn
}

// Dial makes a client. It does no network I/O. The method Run connects.
//
// For an add-on, baseURL ends with /core, for example http://supervisor/core.
// Otherwise baseURL is the address of Home Assistant, for example http://homeassistant.local:8123.
func Dial(_ context.Context, baseURL, token string, log *slog.Logger) *Client {
	if log == nil {
		log = slog.Default()
	}
	c := &Client{
		token: token, log: log,
		backoffBase: time.Second, backoffMax: time.Minute,
		pingInterval: 30 * time.Second, pingTimeout: 10 * time.Second,
	}
	c.wsURL, c.urlErr = websocketURL(baseURL)
	return c
}

// websocketURL builds the WebSocket address from the base address.
func websocketURL(baseURL string) (string, error) {
	u, err := url.Parse(strings.TrimRight(strings.TrimSpace(baseURL), "/"))
	if err != nil || u.Host == "" {
		return "", errors.New("the Home Assistant address is not a valid URL")
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", fmt.Errorf("the Home Assistant address has the scheme %q: use http or https", u.Scheme)
	}
	if strings.HasSuffix(u.Path, "/core") {
		u.Path += "/websocket"
	} else {
		u.Path += "/api/websocket"
	}
	return u.String(), nil
}

// Run connects and keeps the connection. It sends every event to out. After
// each connection that is ready, it sends the event "reconnected" first. When
// the connection fails, Run waits and connects again. Run returns only when
// ctx ends or Home Assistant refuses the token.
func (c *Client) Run(ctx context.Context, out chan<- Event) error {
	if c.urlErr != nil {
		return c.urlErr
	}
	failures := 0
	for {
		cn, err := c.connect(ctx)
		if err == nil {
			failures = 0
			c.setConn(cn)
			err = c.forward(ctx, cn, out)
			c.setConn(nil)
			cn.close()
			if err == nil {
				err = errors.New("the connection closed")
			}
		}
		switch {
		case errors.Is(err, ErrAuth):
			return err
		case ctx.Err() != nil:
			return ctx.Err()
		}
		wait := c.delay(failures)
		failures++
		c.log.Warn("no connection to Home Assistant", "error", err, "retry_in", wait.Round(time.Millisecond))
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// delay is the wait before reconnect number attempt. It has jitter of 20 percent.
func (c *Client) delay(attempt int) time.Duration {
	d := c.backoffBase
	for i := 0; i < attempt && d < c.backoffMax; i++ {
		d *= 2
	}
	d = min(d, c.backoffMax)
	jitter := (rand.Float64()*0.4 - 0.2) * float64(d) //nolint:gosec // jitter, not security
	return d + time.Duration(jitter)
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (c *Client) setConn(cn *conn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cur = cn
}

func (c *Client) conn() *conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

// forward sends "reconnected" and then each event of the connection to out.
// It returns when the connection ends.
func (c *Client) forward(ctx context.Context, cn *conn, out chan<- Event) error {
	if err := deliver(ctx, out, Event{Type: EventReconnected}); err != nil {
		return err
	}
	for {
		select {
		case ev := <-cn.events:
			if err := deliver(ctx, out, ev); err != nil {
				return err
			}
		case <-cn.done:
			// Send the events that came before the connection ended.
			for {
				select {
				case ev := <-cn.events:
					if err := deliver(ctx, out, ev); err != nil {
						return err
					}
				default:
					return cn.err
				}
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func deliver(ctx context.Context, out chan<- Event, ev Event) error {
	select {
	case out <- ev:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Snapshot reads the configuration, the registries and all states on the live connection.
func (c *Client) Snapshot(ctx context.Context) (Snapshot, error) {
	cn := c.conn()
	if cn == nil {
		return Snapshot{}, ErrNotConnected
	}
	var s Snapshot
	for _, q := range []struct {
		command string
		dst     any
	}{
		{"get_config", &s.Config},
		{"config/area_registry/list", &s.Areas},
		{"config/device_registry/list", &s.Devices},
		{"config/entity_registry/list", &s.Entities},
		{"get_states", &s.States},
	} {
		raw, err := cn.call(ctx, q.command, nil)
		if err != nil {
			return Snapshot{}, fmt.Errorf("%s: %w", q.command, err)
		}
		if err := json.Unmarshal(raw, q.dst); err != nil {
			return Snapshot{}, fmt.Errorf("%s: read the answer: %w", q.command, err)
		}
	}
	for i := range s.States {
		s.States[i] = trimState(s.States[i])
	}
	return s, nil
}

// message is any message that Home Assistant sends.
type message struct {
	ID      int             `json:"id"`
	Type    string          `json:"type"`
	Success bool            `json:"success"`
	Result  json.RawMessage `json:"result"`
	Message string          `json:"message"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	Event *struct {
		EventType string          `json:"event_type"`
		Data      json.RawMessage `json:"data"`
	} `json:"event"`
}

// conn is one authenticated connection. One goroutine reads it.
type conn struct {
	ws     *websocket.Conn
	cancel context.CancelFunc

	mu      sync.Mutex
	nextID  int
	pending map[int]chan message

	events chan Event
	done   chan struct{} // closed when the reader ends
	err    error         // set before done closes
}

// connect opens a connection, authenticates and subscribes to the events.
func (c *Client) connect(ctx context.Context) (*conn, error) {
	hctx, hcancel := context.WithTimeout(ctx, handshakeTimeout)
	defer hcancel()
	ws, _, err := websocket.Dial(hctx, c.wsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("open the WebSocket: %w", err)
	}
	ws.SetReadLimit(readLimit)
	if err := authenticate(hctx, ws, c.token); err != nil {
		_ = ws.CloseNow()
		return nil, err
	}
	cctx, cancel := context.WithCancel(ctx)
	cn := &conn{
		ws: ws, cancel: cancel, pending: map[int]chan message{},
		events: make(chan Event, eventBuffer), done: make(chan struct{}),
	}
	go cn.readLoop(cctx)
	go cn.keepAlive(cctx, c.pingInterval, c.pingTimeout)
	for _, ev := range allEvents {
		sctx, scancel := context.WithTimeout(ctx, handshakeTimeout)
		_, err := cn.call(sctx, "subscribe_events", map[string]any{"event_type": ev})
		scancel()
		if err != nil {
			cn.close()
			return nil, fmt.Errorf("subscribe to %s: %w", ev, err)
		}
	}
	return cn, nil
}

// authenticate runs the authentication phase of the protocol.
func authenticate(ctx context.Context, ws *websocket.Conn, token string) error {
	var m message
	if err := readMessage(ctx, ws, &m); err != nil {
		return fmt.Errorf("wait for the authentication request: %w", err)
	}
	if m.Type != "auth_required" {
		return fmt.Errorf("unexpected first message %q", m.Type)
	}
	auth, _ := json.Marshal(map[string]string{"type": "auth", "access_token": token})
	if err := ws.Write(ctx, websocket.MessageText, auth); err != nil {
		return fmt.Errorf("send the access token: %w", err)
	}
	m = message{}
	if err := readMessage(ctx, ws, &m); err != nil {
		return fmt.Errorf("wait for the authentication answer: %w", err)
	}
	switch m.Type {
	case "auth_ok":
		return nil
	case "auth_invalid":
		return fmt.Errorf("%w: %s", ErrAuth, m.Message)
	}
	return fmt.Errorf("unexpected authentication answer %q", m.Type)
}

func readMessage(ctx context.Context, ws *websocket.Conn, m *message) error {
	_, data, err := ws.Read(ctx)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, m)
}

// call sends one command and waits for its result.
func (cn *conn) call(ctx context.Context, command string, extra map[string]any) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()

	ch := make(chan message, 1)
	cn.mu.Lock()
	cn.nextID++
	id := cn.nextID
	cn.pending[id] = ch
	cn.mu.Unlock()
	defer func() {
		cn.mu.Lock()
		delete(cn.pending, id)
		cn.mu.Unlock()
	}()

	req := map[string]any{"id": id, "type": command}
	for k, v := range extra {
		req[k] = v
	}
	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if err := cn.ws.Write(ctx, websocket.MessageText, data); err != nil {
		return nil, err
	}
	select {
	case m := <-ch:
		if !m.Success {
			if m.Error != nil {
				return nil, fmt.Errorf("home assistant refused the command: %s %s", m.Error.Code, m.Error.Message)
			}
			return nil, errors.New("home assistant refused the command")
		}
		return m.Result, nil
	case <-cn.done:
		return nil, cn.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// readLoop reads every message until the connection ends. It never waits
// for the consumer: a result must always get through, even when a consumer
// waits for it.
func (cn *conn) readLoop(ctx context.Context) {
	defer close(cn.done)
	for {
		_, data, err := cn.ws.Read(ctx)
		if err != nil {
			cn.err = err
			return
		}
		var m message
		if err := json.Unmarshal(data, &m); err != nil {
			cn.err = fmt.Errorf("read a message: %w", err)
			_ = cn.ws.CloseNow()
			return
		}
		switch m.Type {
		case "result":
			cn.mu.Lock()
			ch := cn.pending[m.ID]
			cn.mu.Unlock()
			if ch != nil {
				select {
				case ch <- m:
				default:
				}
			}
		case "event":
			ev, ok := toEvent(m)
			if !ok {
				continue
			}
			select {
			case cn.events <- ev:
			default:
				cn.err = errors.New("the consumer is too slow: the event buffer is full")
				_ = cn.ws.CloseNow()
				return
			}
		}
	}
}

// toEvent converts an event message. It returns false for an event that the consumer does not need.
func toEvent(m message) (Event, bool) {
	if m.Event == nil {
		return Event{}, false
	}
	switch m.Event.EventType {
	case "state_changed":
		var d struct {
			EntityID string `json:"entity_id"`
			Old      *State `json:"old_state"`
			New      *State `json:"new_state"`
		}
		if err := json.Unmarshal(m.Event.Data, &d); err != nil || d.EntityID == "" {
			return Event{}, false
		}
		for _, st := range []*State{d.Old, d.New} {
			if st != nil {
				*st = trimState(*st)
			}
		}
		return Event{Type: EventStateChanged, State: &StateChange{EntityID: d.EntityID, Old: d.Old, New: d.New}}, true
	case "area_registry_updated", "device_registry_updated", "entity_registry_updated":
		return Event{Type: EventRegistryUpdated}, true
	}
	return Event{}, false
}

// keepAlive sends a ping on a timer and drops the connection when the answer does not come.
func (cn *conn) keepAlive(ctx context.Context, interval, timeout time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-cn.done:
			return
		case <-t.C:
			pctx, cancel := context.WithTimeout(ctx, timeout)
			err := cn.ws.Ping(pctx)
			cancel()
			if err != nil && ctx.Err() == nil {
				_ = cn.ws.CloseNow()
				return
			}
		}
	}
}

// close ends the connection and waits for the reader.
func (cn *conn) close() {
	cn.cancel()
	_ = cn.ws.CloseNow()
	<-cn.done
}
