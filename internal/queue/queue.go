// Package queue is a persistent FIFO queue of Omnismith writes. The queue
// is a bbolt file. A write stays in the queue until the publisher confirms it.
package queue

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Kind is the kind of a queued write.
type Kind int

const (
	// KindRecord is an upsert of a record by key.
	KindRecord Kind = iota
	// KindState is a partial update of a record with a time.
	KindState
	// KindMetric is a list of metric points of one record.
	KindMetric
)

// Metric is one metric point.
type Metric struct {
	Slug, Value string
	At          time.Time
}

// Ref names a record that a reference attribute points to. The publisher
// replaces it with the Omnismith id of the record when it sends the item.
type Ref struct {
	Template, Key string
}

// Item is one queued write. A KindMetric item holds the points of one
// record. The record is Template and Key.
type Item struct {
	Seq      uint64
	Kind     Kind
	Template string
	Key      string
	// Label names the record in log lines. It can be empty.
	Label string `json:",omitempty"`
	Attrs map[string]string
	Bools map[string]bool
	// Refs maps the slug of a reference attribute to the record that it points to. Only KindRecord items use it.
	Refs    map[string]Ref `json:",omitempty"`
	At      time.Time
	Metrics []Metric
}

// Weight is the number of writes in the item: the number of points of a
// metric item, or 1 for any other item. The count of dropped points uses it.
func (it Item) Weight() int {
	if it.Kind == KindMetric {
		return max(1, len(it.Metrics))
	}
	return 1
}

var (
	bucketItems   = []byte("items")   // key: Seq, value: the item as JSON
	bucketMetrics = []byte("metrics") // key: Seq of each KindMetric item, to find the oldest one fast
	bucketMeta    = []byte("meta")
	keyDropped    = []byte("dropped")
)

// lockTimeout is how long Open waits for the file lock.
const lockTimeout = 500 * time.Millisecond

// Queue is a persistent FIFO queue. It is safe for concurrent use.
type Queue struct {
	db       *bolt.DB
	maxItems int

	mu      sync.Mutex // guards the two fields below and serializes the writes
	n       int
	dropped uint64
}

// Open opens or creates the queue file. The queue holds at most maxItems items.
func Open(path string, maxItems int) (*Queue, error) {
	if maxItems < 1 {
		return nil, errors.New("the queue limit must be 1 or more")
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: lockTimeout, FreelistType: bolt.FreelistMapType})
	if err != nil {
		return nil, fmt.Errorf("open the queue file: %w", err)
	}
	q := &Queue{db: db, maxItems: maxItems}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{bucketItems, bucketMetrics, bucketMeta} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		q.n = tx.Bucket(bucketItems).Stats().KeyN
		if v := tx.Bucket(bucketMeta).Get(keyDropped); len(v) == 8 {
			q.dropped = binary.BigEndian.Uint64(v)
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("prepare the queue file: %w", err)
	}
	return q, nil
}

// Close closes the queue file.
func (q *Queue) Close() error { return q.db.Close() }

// Len returns the number of queued items.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n
}

// Dropped returns the number of points that the queue or the publisher
// dropped. The number survives a restart.
func (q *Queue) Dropped() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}

// AddDropped adds n to the count of dropped points.
func (q *Queue) AddDropped(n uint64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if n == 0 {
		return nil
	}
	total := q.dropped + n
	err := q.db.Update(func(tx *bolt.Tx) error { return putUint64(tx.Bucket(bucketMeta), keyDropped, total) })
	if err != nil {
		return fmt.Errorf("save the count of dropped points: %w", err)
	}
	q.dropped = total
	return nil
}

// Push adds an item at the end and sets its Seq. When the queue is full, it
// first removes the oldest KindMetric item and counts it as dropped. When
// the queue has no metric item, it removes the oldest item of any kind.
func (q *Queue) Push(it Item) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	n, dropped := q.n, q.dropped
	err := q.db.Update(func(tx *bolt.Tx) error {
		items, metrics := tx.Bucket(bucketItems), tx.Bucket(bucketMetrics)
		if n >= q.maxItems {
			weight, err := evictOldest(items, metrics)
			if err != nil {
				return err
			}
			n--
			dropped += uint64(weight) //nolint:gosec // the weight is 1 or more
			if err := putUint64(tx.Bucket(bucketMeta), keyDropped, dropped); err != nil {
				return err
			}
		}
		seq, err := items.NextSequence()
		if err != nil {
			return err
		}
		it.Seq = seq
		raw, err := json.Marshal(it)
		if err != nil {
			return err
		}
		if err := items.Put(seqKey(seq), raw); err != nil {
			return err
		}
		if it.Kind == KindMetric {
			if err := metrics.Put(seqKey(seq), nil); err != nil {
				return err
			}
		}
		n++
		return nil
	})
	if err != nil {
		return fmt.Errorf("push to the queue: %w", err)
	}
	q.n, q.dropped = n, dropped
	return nil
}

// evictOldest removes the oldest metric item, or the oldest item when there
// is no metric item. It returns the weight of the removed item.
func evictOldest(items, metrics *bolt.Bucket) (int, error) {
	key, _ := metrics.Cursor().First()
	if key == nil {
		key, _ = items.Cursor().First()
	}
	if key == nil {
		return 0, nil
	}
	key = append([]byte(nil), key...)
	weight := 1
	var old Item
	if err := json.Unmarshal(items.Get(key), &old); err == nil {
		weight = old.Weight()
	}
	if err := metrics.Delete(key); err != nil {
		return 0, err
	}
	return weight, items.Delete(key)
}

// Peek returns up to n items, oldest first. It does not remove them.
func (q *Queue) Peek(n int) ([]Item, error) {
	var out []Item
	err := q.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucketItems).Cursor()
		for k, v := c.First(); k != nil && len(out) < n; k, v = c.Next() {
			var it Item
			if err := json.Unmarshal(v, &it); err != nil {
				return fmt.Errorf("read item %d: %w", binary.BigEndian.Uint64(k), err)
			}
			out = append(out, it)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read the queue: %w", err)
	}
	return out, nil
}

// Ack removes items that the publisher sent or dropped. A number that is not in the queue is ignored.
func (q *Queue) Ack(seqs ...uint64) error {
	if len(seqs) == 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	removed := 0
	err := q.db.Update(func(tx *bolt.Tx) error {
		items, metrics := tx.Bucket(bucketItems), tx.Bucket(bucketMetrics)
		for _, seq := range seqs {
			key := seqKey(seq)
			if items.Get(key) == nil {
				continue
			}
			if err := items.Delete(key); err != nil {
				return err
			}
			if err := metrics.Delete(key); err != nil {
				return err
			}
			removed++
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("remove from the queue: %w", err)
	}
	q.n -= removed
	return nil
}

func seqKey(seq uint64) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, seq)
	return key
}

func putUint64(b *bolt.Bucket, key []byte, v uint64) error {
	val := make([]byte, 8)
	binary.BigEndian.PutUint64(val, v)
	return b.Put(key, val)
}
