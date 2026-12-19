package queue_test

import (
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/omnismith-apps/ha-bridge/internal/queue"
)

func open(t *testing.T, path string, max int) *queue.Queue {
	t.Helper()
	q, err := queue.Open(path, max)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })
	return q
}

func record(key string) queue.Item {
	return queue.Item{Kind: queue.KindRecord, Template: "ha_entity", Key: key, Attrs: map[string]string{"ha_name": key}}
}

func metric(key, value string, at time.Time) queue.Item {
	return queue.Item{Kind: queue.KindMetric, Template: "ha_entity", Key: key,
		Metrics: []queue.Metric{{Slug: "ha_value", Value: value, At: at}}}
}

func keys(items []queue.Item) []string {
	var out []string
	for _, it := range items {
		out = append(out, it.Key)
	}
	return out
}

func TestQueue_FIFOAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	at := time.Date(2026, 12, 19, 10, 0, 0, 123456000, time.UTC)
	q, err := queue.Open(path, 100)
	if err != nil {
		t.Fatal(err)
	}
	items := []queue.Item{
		record("a"),
		{Kind: queue.KindState, Template: "ha_entity", Key: "b", Attrs: map[string]string{"ha_state": "heat"}, Bools: map[string]bool{"ha_available": true}, At: at},
		metric("c", "21.5", at),
	}
	for _, it := range items {
		if err := q.Push(it); err != nil {
			t.Fatal(err)
		}
	}
	if q.Len() != 3 {
		t.Fatalf("Len = %d", q.Len())
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	q = open(t, path, 100)
	if q.Len() != 3 {
		t.Fatalf("Len after reopen = %d", q.Len())
	}
	got, err := q.Peek(10)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a", "b", "c"}; !reflect.DeepEqual(keys(got), want) {
		t.Fatalf("order = %v, want %v", keys(got), want)
	}
	if got[0].Seq >= got[1].Seq || got[1].Seq >= got[2].Seq || got[0].Seq == 0 {
		t.Errorf("sequence numbers = %d %d %d", got[0].Seq, got[1].Seq, got[2].Seq)
	}
	if got[0].Kind != queue.KindRecord || got[0].Attrs["ha_name"] != "a" || got[0].Template != "ha_entity" {
		t.Errorf("record item = %+v", got[0])
	}
	if got[1].Kind != queue.KindState || got[1].Attrs["ha_state"] != "heat" || !got[1].Bools["ha_available"] || !got[1].At.Equal(at) {
		t.Errorf("state item = %+v", got[1])
	}
	if len(got[2].Metrics) != 1 || got[2].Metrics[0] != (queue.Metric{Slug: "ha_value", Value: "21.5", At: at}) {
		t.Errorf("metric item = %+v", got[2])
	}
}

func TestQueue_PeekLimitsTheCountAndDoesNotRemove(t *testing.T) {
	q := open(t, filepath.Join(t.TempDir(), "q.db"), 100)
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := q.Push(record(k)); err != nil {
			t.Fatal(err)
		}
	}
	got, err := q.Peek(2)
	if err != nil || !reflect.DeepEqual(keys(got), []string{"a", "b"}) {
		t.Fatalf("Peek(2) = %v, %v", keys(got), err)
	}
	if again, _ := q.Peek(2); !reflect.DeepEqual(keys(again), []string{"a", "b"}) || q.Len() != 4 {
		t.Fatalf("Peek must not remove items: %v, Len %d", keys(again), q.Len())
	}
	if none, err := q.Peek(0); err != nil || len(none) != 0 {
		t.Fatalf("Peek(0) = %v, %v", none, err)
	}
}

func TestQueue_AckRemoves(t *testing.T) {
	q := open(t, filepath.Join(t.TempDir(), "q.db"), 100)
	for _, k := range []string{"a", "b", "c"} {
		if err := q.Push(record(k)); err != nil {
			t.Fatal(err)
		}
	}
	items, _ := q.Peek(10)
	if err := q.Ack(items[0].Seq, items[2].Seq, 9999); err != nil {
		t.Fatal(err)
	}
	if q.Len() != 1 {
		t.Fatalf("Len = %d, want 1", q.Len())
	}
	left, _ := q.Peek(10)
	if !reflect.DeepEqual(keys(left), []string{"b"}) {
		t.Fatalf("left = %v", keys(left))
	}
	if err := q.Ack(items[0].Seq); err != nil || q.Len() != 1 {
		t.Fatalf("a second Ack of the same item must change nothing: %v, Len %d", err, q.Len())
	}
	if err := q.Ack(); err != nil {
		t.Fatal(err)
	}
}

func TestQueue_SequenceNeverRepeatsAfterTheQueueEmpties(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	q, _ := queue.Open(path, 10)
	_ = q.Push(record("a"))
	first, _ := q.Peek(1)
	_ = q.Ack(first[0].Seq)
	_ = q.Close()
	q = open(t, path, 10)
	_ = q.Push(record("b"))
	second, _ := q.Peek(1)
	if second[0].Seq <= first[0].Seq {
		t.Fatalf("sequence %d follows %d", second[0].Seq, first[0].Seq)
	}
}

func TestQueue_LimitDropsOldestMetricFirst(t *testing.T) {
	q := open(t, filepath.Join(t.TempDir(), "q.db"), 3)
	at := time.Now()
	for _, it := range []queue.Item{record("rec"), metric("m1", "1", at), metric("m2", "2", at)} {
		if err := q.Push(it); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Push(metric("m3", "3", at)); err != nil {
		t.Fatal(err)
	}
	got, _ := q.Peek(10)
	if want := []string{"rec", "m2", "m3"}; !reflect.DeepEqual(keys(got), want) {
		t.Fatalf("items = %v, want %v", keys(got), want)
	}
	if q.Dropped() != 1 || q.Len() != 3 {
		t.Fatalf("Dropped = %d, Len = %d", q.Dropped(), q.Len())
	}
	// A new record also pushes out the oldest metric and keeps the other record.
	if err := q.Push(record("rec2")); err != nil {
		t.Fatal(err)
	}
	got, _ = q.Peek(10)
	if want := []string{"rec", "m3", "rec2"}; !reflect.DeepEqual(keys(got), want) {
		t.Fatalf("items = %v, want %v", keys(got), want)
	}
	if q.Dropped() != 2 {
		t.Fatalf("Dropped = %d", q.Dropped())
	}
}

func TestQueue_LimitWithoutMetricsDropsTheOldestItem(t *testing.T) {
	q := open(t, filepath.Join(t.TempDir(), "q.db"), 2)
	for _, k := range []string{"a", "b", "c"} {
		if err := q.Push(record(k)); err != nil {
			t.Fatal(err)
		}
	}
	got, _ := q.Peek(10)
	if want := []string{"b", "c"}; !reflect.DeepEqual(keys(got), want) {
		t.Fatalf("items = %v, want %v", keys(got), want)
	}
	if q.Dropped() != 1 {
		t.Fatalf("Dropped = %d", q.Dropped())
	}
}

func TestQueue_DroppedSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	q, _ := queue.Open(path, 1)
	_ = q.Push(metric("a", "1", time.Now()))
	_ = q.Push(metric("b", "2", time.Now()))
	_ = q.Push(metric("c", "3", time.Now()))
	if q.Dropped() != 2 {
		t.Fatalf("Dropped = %d", q.Dropped())
	}
	_ = q.Close()
	q = open(t, path, 1)
	if q.Dropped() != 2 {
		t.Fatalf("Dropped after reopen = %d, want 2", q.Dropped())
	}
	got, _ := q.Peek(10)
	if !reflect.DeepEqual(keys(got), []string{"c"}) {
		t.Fatalf("items = %v", keys(got))
	}
}

func TestQueue_AddDropped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	q, _ := queue.Open(path, 10)
	if err := q.AddDropped(3); err != nil {
		t.Fatal(err)
	}
	if err := q.AddDropped(0); err != nil {
		t.Fatal(err)
	}
	if err := q.AddDropped(2); err != nil {
		t.Fatal(err)
	}
	if q.Dropped() != 5 {
		t.Fatalf("Dropped = %d, want 5", q.Dropped())
	}
	_ = q.Close()
	q = open(t, path, 10)
	if q.Dropped() != 5 {
		t.Fatalf("Dropped after reopen = %d", q.Dropped())
	}
}

func TestQueue_RejectsBadLimit(t *testing.T) {
	if _, err := queue.Open(filepath.Join(t.TempDir(), "q.db"), 0); err == nil {
		t.Fatal("a limit of 0 must be an error")
	}
}

func TestQueue_SecondOpenOfTheSameFileFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	open(t, path, 10)
	if _, err := queue.Open(path, 10); err == nil {
		t.Fatal("two processes must not share a queue file")
	}
}

func TestQueue_ConcurrentPushKeepsEveryItem(t *testing.T) {
	q := open(t, filepath.Join(t.TempDir(), "q.db"), 1000)
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				if err := q.Push(metric("m", strconv.Itoa(g), time.Now())); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	got, _ := q.Peek(1000)
	if len(got) != 100 || q.Len() != 100 {
		t.Fatalf("items = %d, Len = %d", len(got), q.Len())
	}
	seen := map[uint64]bool{}
	for _, it := range got {
		if seen[it.Seq] {
			t.Fatalf("sequence %d appears twice", it.Seq)
		}
		seen[it.Seq] = true
	}
}

// The count of dropped points counts points. An item can hold more than one point.
func TestQueue_DropCountUsesThePointsOfAnItem(t *testing.T) {
	q := open(t, filepath.Join(t.TempDir(), "q.db"), 1)
	at := time.Now()
	two := queue.Item{Kind: queue.KindMetric, Template: "ha_entity", Key: "x", Metrics: []queue.Metric{
		{Slug: "ha_value", Value: "1", At: at}, {Slug: "ha_target_value", Value: "2", At: at},
	}}
	if two.Weight() != 2 || record("r").Weight() != 1 || (queue.Item{Kind: queue.KindMetric}).Weight() != 1 {
		t.Fatal("unexpected weights")
	}
	_ = q.Push(two)
	_ = q.Push(record("r"))
	if q.Dropped() != 2 {
		t.Fatalf("Dropped = %d, want 2", q.Dropped())
	}
}

func TestQueue_LabelSurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	q, _ := queue.Open(path, 10)
	it := record("a")
	it.Label = "sensor.kitchen_temperature"
	_ = q.Push(it)
	_ = q.Close()
	q = open(t, path, 10)
	got, _ := q.Peek(1)
	if len(got) != 1 || got[0].Label != "sensor.kitchen_temperature" {
		t.Fatalf("items = %+v", got)
	}
}

func TestQueue_PushManyKeepsTheOrderAndAssignsSequenceNumbers(t *testing.T) {
	q := open(t, filepath.Join(t.TempDir(), "q.db"), 100)
	at := time.Now()
	if err := q.PushMany([]queue.Item{record("a"), metric("b", "1", at), record("c")}); err != nil {
		t.Fatal(err)
	}
	if err := q.PushMany(nil); err != nil {
		t.Fatal(err)
	}
	if err := q.Push(record("d")); err != nil {
		t.Fatal(err)
	}
	got, _ := q.Peek(10)
	if want := []string{"a", "b", "c", "d"}; !reflect.DeepEqual(keys(got), want) || q.Len() != 4 {
		t.Fatalf("items = %v, Len = %d", keys(got), q.Len())
	}
	for i := 1; i < len(got); i++ {
		if got[i].Seq <= got[i-1].Seq {
			t.Fatalf("sequence numbers = %d, %d", got[i-1].Seq, got[i].Seq)
		}
	}
}

func TestQueue_PushManyAppliesTheLimitToEachItem(t *testing.T) {
	q := open(t, filepath.Join(t.TempDir(), "q.db"), 3)
	at := time.Now()
	if err := q.PushMany([]queue.Item{record("rec"), metric("m1", "1", at), metric("m2", "2", at), metric("m3", "3", at), metric("m4", "4", at)}); err != nil {
		t.Fatal(err)
	}
	got, _ := q.Peek(10)
	if want := []string{"rec", "m3", "m4"}; !reflect.DeepEqual(keys(got), want) {
		t.Fatalf("items = %v, want %v", keys(got), want)
	}
	if q.Dropped() != 2 || q.Len() != 3 {
		t.Fatalf("Dropped = %d, Len = %d", q.Dropped(), q.Len())
	}
}

func TestQueue_MemorySurvivesReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	q, _ := queue.Open(path, 10)
	if got, err := q.LoadMemory("engine"); err != nil || len(got) != 0 {
		t.Fatalf("an empty memory: %v, %v", got, err)
	}
	if err := q.PutMemory("engine", map[string][]byte{"a": []byte("1"), "b": []byte("2")}); err != nil {
		t.Fatal(err)
	}
	if err := q.PutMemory("engine", map[string][]byte{"b": []byte("3")}); err != nil {
		t.Fatal(err)
	}
	if err := q.PutMemory("ids", map[string][]byte{"a": []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if err := q.PutMemory("ids", nil); err != nil {
		t.Fatal(err)
	}
	_ = q.Close()
	q = open(t, path, 10)
	engine, err := q.LoadMemory("engine")
	if err != nil || string(engine["a"]) != "1" || string(engine["b"]) != "3" || len(engine) != 2 {
		t.Fatalf("engine memory = %v, %v", engine, err)
	}
	ids, _ := q.LoadMemory("ids")
	if string(ids["a"]) != "x" || len(ids) != 1 {
		t.Fatalf("ids = %v", ids)
	}
	// The memory is not a queue item.
	if q.Len() != 0 {
		t.Errorf("Len = %d", q.Len())
	}
}

func TestQueue_BindScopeClearsTheMemoryWhenTheProjectChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.db")
	q, _ := queue.Open(path, 10)
	if reset, err := q.BindScope("project-a"); err != nil || reset {
		t.Fatalf("first bind: reset = %v, err = %v", reset, err)
	}
	_ = q.PutMemory("engine", map[string][]byte{"a": []byte("1")})
	_ = q.Push(record("waiting"))
	_ = q.Close()

	q = open(t, path, 10)
	if reset, err := q.BindScope("project-a"); err != nil || reset {
		t.Fatalf("same scope: reset = %v, err = %v", reset, err)
	}
	if got, _ := q.LoadMemory("engine"); len(got) != 1 {
		t.Fatalf("the memory of the same project must stay: %v", got)
	}
	reset, err := q.BindScope("project-b")
	if err != nil || !reset {
		t.Fatalf("new scope: reset = %v, err = %v", reset, err)
	}
	if got, _ := q.LoadMemory("engine"); len(got) != 0 {
		t.Fatalf("the memory of another project must go: %v", got)
	}
	if q.Len() != 1 {
		t.Errorf("the queued items stay: Len = %d", q.Len())
	}
	_ = q.Close()
	q = open(t, path, 10)
	if reset, _ := q.BindScope("project-b"); reset {
		t.Error("the new scope must be stored")
	}
}
