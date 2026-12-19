package engine

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/omnismith-apps/ha-bridge/internal/hass"
	"github.com/omnismith-apps/ha-bridge/internal/publish"
	"github.com/omnismith-apps/ha-bridge/internal/queue"
)

// HassClient is the Home Assistant client that the runner uses. *hass.Client satisfies it.
type HassClient interface {
	Run(ctx context.Context, out chan<- hass.Event) error
	Snapshot(ctx context.Context) (hass.Snapshot, error)
}

// Timing holds the timers of the runner that are not options of the add-on.
// A zero field takes its default. Tests use short values.
type Timing struct {
	// Resend is the time between two re-sends of the on/off values. Default 60 minutes.
	Resend time.Duration
	// Unavailable is the time between two checks for unavailable entities. Default 1 minute.
	Unavailable time.Duration
	// Heartbeat is the time between two heartbeats. Default 10 minutes.
	Heartbeat time.Duration
	// Debounce is the wait after a registry event before the runner reads the snapshot again. Default 2 seconds.
	Debounce time.Duration
	// FlushAfterSync is the wait between a sync and the flush that follows it. Default 2 seconds.
	FlushAfterSync time.Duration
	// Pause is the wait after a quota error before the next flush. Default 15 minutes.
	Pause time.Duration
	// SyncRetry is the wait after a sync that failed. Default 30 seconds.
	SyncRetry time.Duration
}

func (t Timing) withDefaults() Timing {
	def := func(v *time.Duration, d time.Duration) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&t.Resend, 60*time.Minute)
	def(&t.Unavailable, time.Minute)
	def(&t.Heartbeat, 10*time.Minute)
	def(&t.Debounce, 2*time.Second)
	def(&t.FlushAfterSync, 2*time.Second)
	def(&t.Pause, 15*time.Minute)
	def(&t.SyncRetry, 30*time.Second)
	return t
}

// RunnerOptions configure Run.
type RunnerOptions struct {
	Engine    *Engine
	Client    HassClient
	Publisher *publish.Publisher
	Queue     *queue.Queue
	// SampleInterval is the time between two samples of the numeric values.
	SampleInterval time.Duration
	// FlushInterval is the time between two flushes of the queue.
	FlushInterval time.Duration
	Timing        Timing
	Log           *slog.Logger
}

const (
	// errorTTL is how long the last error stays in the health record after the flushes work again.
	errorTTL = time.Hour
	// errorLogEvery limits the log lines for an error that does not change.
	errorLogEvery = 10 * time.Minute
	// shutdownFlush limits the last flush when the runner stops.
	shutdownFlush = 10 * time.Second
	maxErrorText  = 200
)

type runner struct {
	o      RunnerOptions
	log    *slog.Logger
	timing Timing

	synced      bool
	pausedUntil time.Time
	lastFlushOK bool
	lastErr     string
	errAt       time.Time
	lastLogged  string
	lastLogAt   time.Time
}

// Run connects to Home Assistant and drives the engine until ctx ends. One
// goroutine owns the engine: it handles the events and the timers one after
// the other. Run returns nil when ctx ends. It returns an error when the
// Home Assistant client stops for a reason that a retry cannot fix, for
// example a token that Home Assistant refuses.
func Run(ctx context.Context, o RunnerOptions) error {
	r := &runner{o: o, log: o.Log, timing: o.Timing.withDefaults()}
	if r.log == nil {
		r.log = slog.Default()
	}
	return r.run(ctx)
}

func (r *runner) run(ctx context.Context) error {
	events := make(chan hass.Event, 256)
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	clientDone := make(chan error, 1)
	go func() { clientDone <- r.o.Client.Run(cctx, events) }()

	sample, resend, unavailable := time.NewTicker(r.o.SampleInterval), time.NewTicker(r.timing.Resend), time.NewTicker(r.timing.Unavailable)
	flushTick, heartbeat := time.NewTicker(r.o.FlushInterval), time.NewTicker(r.timing.Heartbeat)
	defer func() {
		for _, t := range []*time.Ticker{sample, resend, unavailable, flushTick, heartbeat} {
			t.Stop()
		}
	}()
	stopped := func() *time.Timer {
		t := time.NewTimer(time.Hour)
		t.Stop()
		return t
	}
	debounce, flushSoon, syncRetry := stopped(), stopped(), stopped()
	defer func() {
		debounce.Stop()
		flushSoon.Stop()
		syncRetry.Stop()
	}()

	doSync := func() {
		if r.sync(ctx) {
			flushSoon.Reset(r.timing.FlushAfterSync)
		} else if ctx.Err() == nil {
			syncRetry.Reset(r.timing.SyncRetry)
		}
	}
	for {
		select {
		case <-ctx.Done():
			r.shutdown()
			return nil
		case err := <-clientDone:
			if ctx.Err() != nil {
				r.shutdown()
				return nil
			}
			return err
		case ev := <-events:
			switch ev.Type {
			case hass.EventReconnected:
				debounce.Stop()
				syncRetry.Stop()
				doSync()
			case hass.EventRegistryUpdated:
				debounce.Reset(r.timing.Debounce)
			default:
				r.o.Engine.Handle(ev, time.Now())
			}
		case <-debounce.C:
			doSync()
		case <-syncRetry.C:
			doSync()
		case <-sample.C:
			if r.synced {
				r.o.Engine.Sample(time.Now())
			}
		case <-resend.C:
			if r.synced {
				r.o.Engine.ResendOnOff(time.Now())
			}
		case <-unavailable.C:
			if r.synced {
				r.o.Engine.CheckUnavailable(time.Now())
			}
		case <-flushTick.C:
			r.flush(ctx)
		case <-flushSoon.C:
			r.flush(ctx)
		case <-heartbeat.C:
			r.heartbeat()
		}
	}
}

// sync reads a snapshot and gives it to the engine. It tells whether that worked.
func (r *runner) sync(ctx context.Context) bool {
	snap, err := r.o.Client.Snapshot(ctx)
	if err == nil {
		err = r.o.Engine.Sync(ctx, snap, time.Now())
	}
	if err != nil {
		if ctx.Err() == nil {
			r.log.Warn("cannot read Home Assistant into the engine", "error", err, "retry_in", r.timing.SyncRetry)
			r.recordError("sync: " + err.Error())
		}
		return false
	}
	if !r.synced {
		r.synced = true
		r.log.Info("ha-bridge is ready", "entities", r.o.Engine.SelectedCount(),
			"estimated_points_per_month", r.o.Engine.EstimatePointsPerMonth(r.o.SampleInterval))
	}
	return true
}

// flush drains the queue, unless a quota pause is on.
func (r *runner) flush(ctx context.Context) {
	now := time.Now()
	if now.Before(r.pausedUntil) {
		return
	}
	stats, err := r.o.Publisher.Flush(ctx)
	if ctx.Err() != nil {
		return
	}
	switch {
	case stats.Paused:
		r.pausedUntil = now.Add(r.timing.Pause)
		r.lastFlushOK = false
		r.recordError("quota: " + err.Error())
		r.logProblem("Omnismith refused writes because of a quota: the writes wait in the queue", err, "pause", r.timing.Pause)
	case err != nil:
		r.lastFlushOK = false
		r.recordError("flush: " + err.Error())
		r.logProblem("cannot send the queue to Omnismith: the writes wait in the queue", err, "queue", r.o.Queue.Len())
	default:
		if !r.lastFlushOK && r.lastLogged != "" {
			r.log.Info("the queue goes to Omnismith again", "sent", stats.Sent, "dropped", stats.Dropped)
			r.lastLogged = ""
		}
		r.lastFlushOK = true
	}
}

// logProblem logs a failed flush. A problem that does not change is logged once in a while.
func (r *runner) logProblem(msg string, err error, args ...any) {
	text := err.Error()
	now := time.Now()
	if text == r.lastLogged && now.Sub(r.lastLogAt) < errorLogEvery {
		return
	}
	r.lastLogged, r.lastLogAt = text, now
	r.log.Warn(msg, append(args, "error", text)...)
}

// heartbeat writes the health of the add-on. It does so only after a flush
// that worked, so that a long outage does not fill the queue with heartbeats.
func (r *runner) heartbeat() {
	if !r.synced || !r.lastFlushOK {
		return
	}
	now := time.Now()
	if r.lastErr != "" && now.Sub(r.errAt) > errorTTL {
		r.lastErr = ""
	}
	r.o.Engine.Heartbeat(now, r.o.Queue.Len(), r.o.Queue.Dropped(), r.lastErr)
}

func (r *runner) recordError(msg string) {
	if len(msg) > maxErrorText {
		msg = msg[:maxErrorText]
	}
	r.errAt = time.Now()
	r.lastErr = fmt.Sprintf("%s %s", r.errAt.UTC().Format(time.RFC3339), msg)
}

// shutdown makes one last flush, so that a restart does not leave writes in the queue that the network could take now.
func (r *runner) shutdown() {
	if time.Now().Before(r.pausedUntil) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownFlush)
	defer cancel()
	if _, err := r.o.Publisher.Flush(ctx); err != nil {
		r.log.Info("the last flush did not finish: the queue keeps the writes", "error", err)
	}
}
