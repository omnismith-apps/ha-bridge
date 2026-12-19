// Package publish drains the write queue into Omnismith.
package publish

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/omnismith-apps/go-kit/omni"

	"github.com/omnismith-apps/ha-bridge/internal/queue"
)

const (
	// defaultStepSize is the most items that one step reads from the queue. A
	// large step lets the publisher merge the points of one record.
	defaultStepSize = 500
	// defaultMaxItems and defaultMaxTime limit one flush, so that a long
	// backlog does not keep the runner from its other work.
	defaultMaxItems = 2000
	defaultMaxTime  = 20 * time.Second
	// ingestWorkers is the most metric requests that run at the same time.
	ingestWorkers = 4
	// pointsPerRequest is the most points in one metric request.
	pointsPerRequest = 100
	// missingRecordWait is how long an item waits for a record that does not
	// exist. After that time, the publisher drops the item. The record can be
	// gone because a user deleted it in Omnismith.
	missingRecordWait = 15 * time.Minute
)

// IDs holds the Omnismith id of each record that the publisher knows.
type IDs interface {
	// ID returns the id of a record, or false when the id is not known.
	ID(template, key string) (string, bool)
	// SetID stores the id of a record. An empty id removes the entry.
	SetID(template, key, id string)
}

type idCache struct {
	mu sync.Mutex
	m  map[string]string
}

// NewIDs makes an empty id cache that is safe for concurrent use.
func NewIDs() IDs { return &idCache{m: map[string]string{}} }

func (c *idCache) ID(template, key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	id, ok := c.m[template+"\x00"+key]
	return id, ok
}

func (c *idCache) SetID(template, key, id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id == "" {
		delete(c.m, template+"\x00"+key)
		return
	}
	c.m[template+"\x00"+key] = id
}

// idGroup is the group of the queue memory that holds the ids of the records.
const idGroup = "ids"

type storedIDs struct {
	idCache
	mem queue.Memory
}

// NewStoredIDs makes an id cache that also keeps the ids in the memory of the
// queue file. After a restart the cache has the ids that it had before, so
// that the publisher needs no lookup of a known record. This matters when the
// network is not there yet.
func NewStoredIDs(mem queue.Memory) (IDs, error) {
	stored, err := mem.LoadMemory(idGroup)
	if err != nil {
		return nil, err
	}
	c := &storedIDs{idCache: idCache{m: make(map[string]string, len(stored))}, mem: mem}
	for k, v := range stored {
		if len(v) > 0 {
			c.m[k] = string(v)
		}
	}
	return c, nil
}

// SetID stores an id in the cache and in the memory. The memory is a help:
// the publisher finds an id again by key, so an error of the memory is not an error of the caller.
func (c *storedIDs) SetID(template, key, id string) {
	c.idCache.SetID(template, key, id)
	_ = c.mem.PutMemory(idGroup, map[string][]byte{template + "\x00" + key: []byte(id)})
}

// Stats is the result of one flush. Sent and Dropped count writes: a metric
// point is one write.
type Stats struct {
	Sent, Dropped int
	// Paused is true when Omnismith refused a write because of a quota. The caller must wait before the next flush.
	Paused bool
	// Limited is true when the flush ended at its limit and the queue still holds items. The caller can flush again soon.
	Limited bool
	// Waiting is true when the flush ended at an item that must wait, without an error. A record that is not there is an example.
	Waiting bool
	// Stalled is the number of flushes in a row that ended at the same item for a reason that is not an outage.
	// StalledAt names that item.
	Stalled   int
	StalledAt string
}

// Publisher sends queued writes to Omnismith in the order of the queue.
type Publisher struct {
	q   *queue.Queue
	c   *omni.Client
	ids IDs
	log *slog.Logger
	now func() time.Time

	stepSize, maxItems int
	maxTime            time.Duration

	// The fields below are used by the one goroutine that calls Flush.
	refused map[string]bool      // records that Omnismith refused to create
	missing map[string]time.Time // records that do not exist, with the time of the first check
	stall   stall
}

// stall is the item that the last flushes could not move.
type stall struct {
	seq   uint64
	n     int
	label string
}

// New makes a publisher.
func New(q *queue.Queue, c *omni.Client, ids IDs, log *slog.Logger) *Publisher {
	if log == nil {
		log = slog.Default()
	}
	return &Publisher{q: q, c: c, ids: ids, log: log, now: time.Now,
		stepSize: defaultStepSize, maxItems: defaultMaxItems, maxTime: defaultMaxTime,
		refused: map[string]bool{}, missing: map[string]time.Time{}}
}

// result is the outcome of the work on some items.
type result struct {
	acked   []uint64
	sent    int
	dropped int
	paused  bool
	// stop is true when the flush must end here. The items that the result does not ack stay in the queue.
	stop bool
	err  error
}

func (r *result) merge(o result) {
	r.acked = append(r.acked, o.acked...)
	r.sent += o.sent
	r.dropped += o.dropped
	r.paused = r.paused || o.paused
	r.stop = r.stop || o.stop
	if r.err == nil {
		r.err = o.err
	}
}

// Flush sends the queue once, in order. It returns when the queue is empty,
// when a write cannot go on, or when the flush reaches its limit of items or
// time. A network error, a 429 and a 5xx keep the item in the queue and end
// the flush with an error. A 402 does the same and sets Paused. A 4xx that
// belongs to one item drops that item and the flush goes on.
func (p *Publisher) Flush(ctx context.Context) (Stats, error) {
	var total Stats
	start := time.Now()
	processed := 0
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		items, err := p.q.Peek(min(p.stepSize, p.maxItems-processed))
		if err != nil {
			return total, err
		}
		if len(items) == 0 {
			p.stall = stall{}
			return total, nil
		}
		res := p.step(ctx, items)
		if err := p.q.Ack(res.acked...); err != nil {
			return total, err
		}
		if err := p.q.AddDropped(uint64(res.dropped)); err != nil { //nolint:gosec // the count is not negative
			return total, err
		}
		processed += len(res.acked)
		total.Sent += res.sent
		total.Dropped += res.dropped
		total.Paused = total.Paused || res.paused
		if res.stop || res.err != nil {
			total.Waiting = res.err == nil && !res.paused
			p.noteStop(&total, res)
			return total, res.err
		}
		if len(res.acked) == 0 {
			return total, errors.New("the publisher made no progress")
		}
		if processed >= p.maxItems || time.Since(start) >= p.maxTime {
			p.stall = stall{}
			total.Limited = p.q.Len() > 0
			return total, nil
		}
	}
}

// noteStop counts the flushes that end at the same item. An item that waits
// for a record, or that Omnismith answers with a 409 again and again, is a
// stall. A network error, a quota pause and a busy server are not.
func (p *Publisher) noteStop(total *Stats, res result) {
	var api *omni.APIError
	counts := !res.paused && (res.err == nil || (errors.As(res.err, &api) && api.Status == http.StatusConflict))
	if !counts {
		p.stall = stall{}
		return
	}
	rest, err := p.q.Peek(1)
	if err != nil || len(rest) == 0 {
		p.stall = stall{}
		return
	}
	if p.stall.seq == rest[0].Seq {
		p.stall.n++
	} else {
		p.stall = stall{seq: rest[0].Seq, n: 1, label: name(rest[0])}
	}
	total.Stalled, total.StalledAt = p.stall.n, p.stall.label
}

// step works through the items in order. It ends at the first item that must wait.
func (p *Publisher) step(ctx context.Context, items []queue.Item) result {
	var total result
	for i := 0; i < len(items); {
		j := i + 1
		for j < len(items) && items[j].Kind == items[i].Kind && items[i].Kind != queue.KindState {
			j++
		}
		var r result
		switch items[i].Kind {
		case queue.KindRecord:
			r = p.upsertRecords(ctx, items[i:j])
		case queue.KindState:
			r = p.updateState(ctx, items[i])
		case queue.KindMetric:
			r = p.ingestMetrics(ctx, items[i:j])
		default:
			p.log.Error("dropped a queue item of an unknown kind", "kind", items[i].Kind)
			r = result{acked: []uint64{items[i].Seq}, dropped: items[i].Weight()}
		}
		total.merge(r)
		if total.stop || total.err != nil {
			return total
		}
		i = j
	}
	return total
}

// verdict tells what to do with an item after an error.
type verdict int

const (
	verdictRetry verdict = iota // keep the item and end the flush with the error
	verdictDrop                 // drop the item and go on
	verdictPause                // keep the item and wait for a quota
)

// classify decides what an error means for the item.
func classify(err error) verdict {
	var ae *omni.APIError
	if !errors.As(err, &ae) {
		return verdictRetry // network error, timeout or any other error
	}
	switch {
	case ae.Status == 402:
		return verdictPause
	case ae.Status == 401, ae.Status == 403, ae.Status == 408, ae.Status == 409, ae.Status == 429, ae.Status >= 500:
		// The token, the grant, a key race or the load of the server. It is not a fault of the item.
		return verdictRetry
	case ae.Status >= 400:
		return verdictDrop
	}
	return verdictRetry
}

func recordID(template, key string) string { return template + "\x00" + key }

// resolution is the result of the search for the id of a record.
type resolution int

const (
	resolved resolution = iota
	refused             // Omnismith refused to create the record
	absent              // the record does not exist
)

// resolve finds the id of a record in the cache, or in Omnismith by key.
func (p *Publisher) resolve(ctx context.Context, template, key string) (string, resolution, error) {
	if id, ok := p.ids.ID(template, key); ok {
		return id, resolved, nil
	}
	if p.refused[recordID(template, key)] {
		return "", refused, nil
	}
	id, found, err := p.c.EntityByKey(ctx, template, key)
	if err != nil {
		return "", resolved, err
	}
	if !found {
		return "", absent, nil
	}
	p.ids.SetID(template, key, id)
	delete(p.missing, recordID(template, key))
	return id, resolved, nil
}

// wait tells whether an item must keep waiting for a record that does not exist.
// It returns false when the wait limit is over and the item is to be dropped.
func (p *Publisher) wait(it queue.Item) bool {
	rid := recordID(it.Template, it.Key)
	since, ok := p.missing[rid]
	if !ok {
		p.missing[rid] = p.now()
		p.log.Warn("waiting for a record that does not exist", "record", name(it), "wait_limit", missingRecordWait)
		return true
	}
	return p.now().Sub(since) < missingRecordWait
}

func name(it queue.Item) string {
	if it.Label != "" {
		return it.Label
	}
	return it.Key
}

// dropItem logs and counts an item that the publisher gives up.
func (p *Publisher) dropItem(it queue.Item, reason string, err error) result {
	args := []any{"record", name(it), "template", it.Template, "kind", it.Kind, "writes", it.Weight(), "reason", reason}
	if err != nil {
		args = append(args, "error", err)
	}
	p.log.Warn("dropped a write", args...)
	return result{acked: []uint64{it.Seq}, dropped: it.Weight()}
}

// upsertRecords sends consecutive record items as batch requests.
func (p *Publisher) upsertRecords(ctx context.Context, items []queue.Item) result {
	var total result
	for len(items) > 0 {
		batch, ops, err := p.buildBatch(ctx, items)
		if err != nil {
			total.merge(p.failure(err))
			return total
		}
		total.merge(p.upsertBatch(ctx, batch, ops))
		if total.stop || total.err != nil {
			return total
		}
		items = items[len(batch):]
	}
	return total
}

// buildBatch takes items for one batch request and makes the operations. A
// reference becomes the id of the record that it points to. The batch ends
// before an item that points to a record of the same batch, because the id
// of that record is not known until the batch is sent.
func (p *Publisher) buildBatch(ctx context.Context, items []queue.Item) ([]queue.Item, []omni.Upsert, error) {
	var ops []omni.Upsert
	pending := map[string]bool{}
	n := 0
	for ; n < len(items) && n < omni.MaxBatch; n++ {
		it := items[n]
		attrs := make(map[string]any, len(it.Attrs)+len(it.Bools)+len(it.Refs))
		for k, v := range it.Attrs {
			attrs[k] = v
		}
		for k, v := range it.Bools {
			attrs[k] = v
		}
		wait := false
		for slug, ref := range it.Refs {
			if _, known := p.ids.ID(ref.Template, ref.Key); !known && pending[recordID(ref.Template, ref.Key)] {
				wait = true
				break
			}
			id, res, err := p.resolve(ctx, ref.Template, ref.Key)
			if err != nil {
				return nil, nil, err
			}
			if res != resolved {
				p.log.Warn("wrote a record without a reference to a record that is not there",
					"record", name(it), "reference", slug, "target", ref.Key)
				continue
			}
			attrs[slug] = id
		}
		if wait {
			break
		}
		ops = append(ops, omni.Upsert{Template: it.Template, Key: it.Key, Attrs: attrs})
		pending[recordID(it.Template, it.Key)] = true
	}
	return items[:n], ops, nil
}

func (p *Publisher) upsertBatch(ctx context.Context, items []queue.Item, ops []omni.Upsert) result {
	results, err := p.c.BatchUpsert(ctx, ops)
	if err != nil {
		switch classify(err) {
		case verdictDrop:
			if len(items) > 1 {
				// One item can be the cause. Send the items one by one.
				var total result
				for i, it := range items {
					total.merge(p.upsertBatch(ctx, []queue.Item{it}, ops[i:i+1]))
					if total.stop || total.err != nil {
						return total
					}
				}
				return total
			}
			p.refused[recordID(items[0].Template, items[0].Key)] = true
			return p.dropItem(items[0], "Omnismith refused the record", err)
		case verdictPause:
			return result{stop: true, paused: true, err: err}
		}
		return result{stop: true, err: err}
	}
	var total result
	for i, it := range items {
		rid := recordID(it.Template, it.Key)
		r := results[i]
		if r.Err == nil {
			p.ids.SetID(it.Template, it.Key, r.ID)
			delete(p.refused, rid)
			delete(p.missing, rid)
			total.merge(result{acked: []uint64{it.Seq}, sent: 1})
			continue
		}
		switch classify(r.Err) {
		case verdictDrop:
			p.refused[rid] = true
			total.merge(p.dropItem(it, "Omnismith refused the record", r.Err))
		case verdictPause:
			total.merge(result{stop: true, paused: true, err: r.Err})
		default:
			total.merge(result{stop: true, err: r.Err})
		}
	}
	return total
}

// updateState sends one state item as a partial update with a time.
func (p *Publisher) updateState(ctx context.Context, it queue.Item) result {
	id, res, err := p.resolve(ctx, it.Template, it.Key)
	if err != nil {
		return p.failure(err)
	}
	switch res {
	case refused:
		return p.dropItem(it, "the record was refused earlier", nil)
	case absent:
		if p.wait(it) {
			return result{stop: true}
		}
		return p.dropItem(it, "the record does not exist", nil)
	}
	at := it.At
	if at.IsZero() {
		at = p.now()
	}
	attrs := make(map[string]omni.Backfill, len(it.Attrs)+len(it.Bools))
	for k, v := range it.Attrs {
		attrs[k] = omni.Backfill{Value: v, At: at}
	}
	for k, v := range it.Bools {
		attrs[k] = omni.Backfill{Value: v, At: at}
	}
	if err := p.c.UpdateEntity(ctx, id, attrs); err != nil {
		return p.afterWriteError(it, err)
	}
	return result{acked: []uint64{it.Seq}, sent: 1}
}

// failure converts an error of a read into a result.
func (p *Publisher) failure(err error) result {
	if classify(err) == verdictPause {
		return result{stop: true, paused: true, err: err}
	}
	return result{stop: true, err: err}
}

// afterWriteError converts the error of a write to a known record into a result.
func (p *Publisher) afterWriteError(it queue.Item, err error) result {
	if errors.Is(err, omni.ErrNotFound) {
		// The cached id is stale: a user deleted the record. Look for it again at the next flush.
		p.ids.SetID(it.Template, it.Key, "")
		p.log.Warn("a record is gone from Omnismith", "record", name(it))
		return result{stop: true}
	}
	switch classify(err) {
	case verdictDrop:
		return p.dropItem(it, "Omnismith refused the write", err)
	case verdictPause:
		return result{stop: true, paused: true, err: err}
	}
	return result{stop: true, err: err}
}

// request is one metric request. It holds the points of one or more items of one record.
type request struct {
	items  []int // indexes in the group
	points []omni.Metric
}

// chain is the list of the metric items of one record, with the id of the record.
type chain struct {
	id    string
	items []int
}

// ingestMetrics sends consecutive metric items. Items of one record go out
// in order. Different records go out at the same time. Items stay when the
// record is not known and the wait is not over.
func (p *Publisher) ingestMetrics(ctx context.Context, items []queue.Item) result {
	var total result
	chains := map[string]*chain{}
	var order []*chain
	cut := len(items)
	for i, it := range items {
		id, res, err := p.resolve(ctx, it.Template, it.Key)
		if err != nil {
			cut = i
			total.merge(p.failure(err))
			break
		}
		if res == resolved {
			rid := recordID(it.Template, it.Key)
			ch := chains[rid]
			if ch == nil {
				ch = &chain{id: id}
				chains[rid] = ch
				order = append(order, ch)
			}
			ch.items = append(ch.items, i)
			continue
		}
		if res == refused {
			total.merge(p.dropItem(it, "the record was refused earlier", nil))
			continue
		}
		// The record does not exist.
		if p.wait(it) {
			cut = i
			total.stop = true
			break
		}
		total.merge(p.dropItem(it, "the record does not exist", nil))
	}
	items = items[:cut]

	outcomes := make([]result, len(order))
	sem := make(chan struct{}, ingestWorkers)
	var wg sync.WaitGroup
	for n, ch := range order {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			outcomes[n] = p.sendChain(ctx, items, ch)
		}()
	}
	wg.Wait()
	for _, o := range outcomes {
		total.merge(o)
	}
	return total
}

// sendChain sends the items of one record in order. It stops at the first item that cannot go.
func (p *Publisher) sendChain(ctx context.Context, items []queue.Item, ch *chain) result {
	var total result
	for _, req := range buildRequests(items, ch.items) {
		r := p.sendRequest(ctx, items, ch, req)
		total.merge(r)
		if r.stop || r.err != nil {
			return total
		}
	}
	return total
}

// buildRequests joins the points of the items into requests of at most 100 points.
func buildRequests(items []queue.Item, idx []int) []request {
	var out []request
	var cur request
	for _, i := range idx {
		pts := toMetrics(items[i])
		if len(cur.items) > 0 && len(cur.points)+len(pts) > pointsPerRequest {
			out = append(out, cur)
			cur = request{}
		}
		cur.items = append(cur.items, i)
		cur.points = append(cur.points, pts...)
	}
	if len(cur.items) > 0 {
		out = append(out, cur)
	}
	return out
}

// sendRequest sends one metric request. When Omnismith refuses a request with
// more than one item, it sends the items one by one to find the item at fault.
func (p *Publisher) sendRequest(ctx context.Context, items []queue.Item, ch *chain, req request) result {
	if len(req.points) > 0 {
		if err := p.c.IngestMetrics(ctx, ch.id, req.points); err != nil {
			if len(req.items) > 1 && classify(err) == verdictDrop {
				var total result
				for _, i := range req.items {
					r := p.sendRequest(ctx, items, ch, request{items: []int{i}, points: toMetrics(items[i])})
					total.merge(r)
					if r.stop || r.err != nil {
						return total
					}
				}
				return total
			}
			return p.afterWriteError(items[req.items[0]], err)
		}
	}
	var total result
	for _, i := range req.items {
		total.merge(result{acked: []uint64{items[i].Seq}, sent: items[i].Weight()})
	}
	return total
}

func toMetrics(it queue.Item) []omni.Metric {
	out := make([]omni.Metric, 0, len(it.Metrics))
	for _, m := range it.Metrics {
		out = append(out, omni.Metric{Slug: m.Slug, Value: m.Value, At: m.At})
	}
	return out
}
