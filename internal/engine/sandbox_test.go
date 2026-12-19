//go:build sandbox

package engine_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/omnismith-apps/go-kit/omni"
	"github.com/omnismith-apps/go-kit/schema"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/engine"
	"github.com/omnismith-apps/ha-bridge/internal/publish"
	"github.com/omnismith-apps/ha-bridge/internal/queue"
	"github.com/omnismith-apps/ha-bridge/internal/selection"
)

// countingTransport records the method and path of every request.
type countingTransport struct {
	mu   sync.Mutex
	reqs []string
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.mu.Lock()
	c.reqs = append(c.reqs, r.Method+" "+r.URL.Path)
	c.mu.Unlock()
	return http.DefaultTransport.RoundTrip(r)
}

func (c *countingTransport) writes() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, r := range c.reqs {
		if r[:4] != "GET " {
			out = append(out, r)
		}
	}
	return out
}

func (c *countingTransport) reset() {
	c.mu.Lock()
	c.reqs = nil
	c.mu.Unlock()
}

// TestSandbox_RestartWritesNoDimensions runs the restart scenario against a
// real Omnismith API. It checks that the engine reads the real response
// formats the same way as the formats of omnitest. Set OMNISMITH_BASE_URL,
// OMNISMITH_ACCESS_TOKEN and OMNISMITH_PROJECT_ID to a test project.
func TestSandbox_RestartWritesNoDimensions(t *testing.T) {
	ctx := context.Background()
	s := omni.SettingsFromEnv(os.Getenv)
	if s.Token == "" || s.ProjectID == "" {
		t.Skip("OMNISMITH_ACCESS_TOKEN and OMNISMITH_PROJECT_ID are not set")
	}
	tr := &countingTransport{}
	s.Transport, s.Logger, s.Retries = tr, quiet(), omni.DefaultRetries
	c, err := omni.New(s)
	if err != nil {
		t.Fatal(err)
	}
	cur, err := c.ReadSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := schema.Apply(ctx, c, catalog.Desired(), cur, quiet()); err != nil {
		t.Fatal(err)
	}
	site := fmt.Sprintf("sandbox-%d", time.Now().UnixNano())
	snap := snapshot(t)
	now := time.Now().UTC().Truncate(time.Second)

	// The first process creates every record.
	q1, err := queue.Open(filepath.Join(t.TempDir(), "queue.db"), 100000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q1.Close() })
	ids1 := publish.NewIDs()
	first := engine.New(engine.Options{SiteID: site, AddonVersion: "0.1.0", Rules: selection.Rules{}, Queue: q1, IDs: ids1, Reader: c, Log: quiet()})
	if err := first.Sync(ctx, snap, now); err != nil {
		t.Fatal(err)
	}
	p := publish.New(q1, c, ids1, quiet())
	deadline := time.Now().Add(30 * time.Second)
	for q1.Len() > 0 && time.Now().Before(deadline) {
		if _, err := p.Flush(ctx); err != nil {
			t.Logf("flush: %v", err)
		}
		if q1.Len() > 0 {
			time.Sleep(500 * time.Millisecond)
		}
	}
	if q1.Len() != 0 {
		t.Fatalf("the first process left %d items in the queue", q1.Len())
	}
	// The platform processes writes asynchronously.
	time.Sleep(2 * time.Second)

	// A new process with empty memory and a new queue: it must only read.
	tr.reset()
	q2, err := queue.Open(filepath.Join(t.TempDir(), "queue.db"), 100000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q2.Close() })
	second := engine.New(engine.Options{SiteID: site, AddonVersion: "0.1.0", Rules: selection.Rules{}, Queue: q2, IDs: publish.NewIDs(), Reader: c, Log: quiet()})
	if err := second.Sync(ctx, snap, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	items, err := q2.Peek(100000)
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		if it.Kind == queue.KindRecord || it.Kind == queue.KindState {
			t.Errorf("a restart queued %v %s %s attrs=%v bools=%v", it.Kind, it.Template, it.Key, it.Attrs, it.Bools)
		}
	}
	if w := tr.writes(); len(w) != 0 {
		t.Errorf("a restart sent writes: %v", w)
	}
}
