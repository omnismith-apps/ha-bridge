package engine

import (
	"context"
	"errors"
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

// Flusher sends the queue to Omnismith. *publish.Publisher satisfies it.
type Flusher interface {
	Flush(ctx context.Context) (publish.Stats, error)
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
	// Recheck is the least time between two reads of the records that the engine queued without a read. Default 10 minutes.
	Recheck time.Duration
	// FlushMore is the wait before the next flush when a flush ended at its limit and the queue holds more. Default 1 second.
	FlushMore time.Duration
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
	def(&t.FlushMore, time.Second)
	def(&t.Recheck, 10*time.Minute)
	return t
}

// RunnerOptions configure Run.
type RunnerOptions struct {
	Engine    *Engine
	Client    HassClient
	Publisher Flusher
	Queue     *queue.Queue
	// SampleInterval is the time between two repeats of a numeric value that does not change.
	SampleInterval time.Duration
	// FlushInterval is the time between two flushes of the queue.
	FlushInterval time.Duration
	// Ready tells whether the publisher may flush. It can be nil. The runner reads Home Assistant, queues
	// and samples before Ready is true. It sends nothing before. The schema check sets it.
	Ready  func() bool
	Timing Timing
	Log    *slog.Logger
}

const (
	// errorTTL is how long the last error stays in the health record after the flushes work again.
	errorTTL = time.Hour
	// errorLogEvery limits the log lines for an error that does not change.
	errorLogEvery = 10 * time.Minute
	// shutdownFlush limits the last flush when the runner stops.
	shutdownFlush = 10 * time.Second
	maxErrorText  = 200
	// stallReportAfter is the number of flushes at the same item after which the runner reports a stall.
	stallReportAfter = 3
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
	lastRecheck time.Time
	recheck     bool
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
			if r.synced {
				r.o.Engine.EmitHeld(time.Now())
			}
			r.flushAndSchedule(ctx, flushSoon, debounce)
		case <-flushSoon.C:
			r.flushAndSchedule(ctx, flushSoon, debounce)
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
		low, high := r.o.Engine.EstimatePointsPerMonth(r.o.SampleInterval, r.o.Engine.MinPointGap())
		r.log.Info("ha-bridge is ready", "entities", r.o.Engine.SelectedCount(),
			"estimated_points_per_month_min", low, "estimated_points_per_month_max", high)
	}
	return true
}

// flushAndSchedule flushes. It sets the timer for the next flush when the queue holds more. It sets
// the timer of a sync when the engine has records that it did not check and a flush worked.
func (r *runner) flushAndSchedule(ctx context.Context, flushSoon, sync *time.Timer) {
	if r.flush(ctx) {
		flushSoon.Reset(r.timing.FlushMore)
	}
	if r.recheck {
		r.recheck = false
		sync.Reset(r.timing.Debounce)
	}
}

// flush drains the queue, unless a quota pause is on or the schema is not ready. It tells whether the
// queue holds more and the next flush must come soon.
func (r *runner) flush(ctx context.Context) (more bool) {
	now := time.Now()
	if now.Before(r.pausedUntil) || !r.ready() {
		return false
	}
	stats, err := r.o.Publisher.Flush(ctx)
	if ctx.Err() != nil {
		return false
	}
	switch {
	case stats.Paused:
		r.pausedUntil = now.Add(r.timing.Pause)
		r.lastFlushOK = false
		if err == nil {
			err = errors.New("the quota of Omnismith refused the writes")
		}
		r.recordError("quota: " + err.Error())
		r.logProblem("Omnismith refused writes because of a quota: the writes wait in the queue", err, "pause", r.timing.Pause)
	case err != nil:
		r.lastFlushOK = false
		r.recordError(r.problemText(stats, "flush: "+err.Error()))
		r.logProblem("cannot send the queue to Omnismith: the writes wait in the queue", err, "queue", r.o.Queue.Len())
	case stats.Waiting:
		// The flush ended at an item that must wait. Omnismith is there, but the queue does not move.
		r.lastFlushOK = false
		if text := r.problemText(stats, ""); text != "" {
			r.recordError(text)
			r.logProblem("the queue does not move: the writes wait in the queue", errors.New(text), "queue", r.o.Queue.Len())
		}
	default:
		if !r.lastFlushOK && r.lastLogged != "" {
			r.log.Info("the queue goes to Omnismith again", "sent", stats.Sent, "dropped", stats.Dropped)
			r.lastLogged = ""
		}
		r.lastFlushOK = true
		if r.o.Engine.Unchecked() > 0 && now.Sub(r.lastRecheck) >= r.timing.Recheck {
			r.lastRecheck, r.recheck = now, true
		}
		return stats.Limited
	}
	return false
}

func (r *runner) ready() bool { return r.o.Ready == nil || r.o.Ready() }

// problemText tells about a stall when the flushes end at the same item
// again and again. Otherwise it returns the fallback.
func (r *runner) problemText(stats publish.Stats, fallback string) string {
	if stats.Stalled >= stallReportAfter {
		return fmt.Sprintf("queue stalled at %s for %d flushes", stats.StalledAt, stats.Stalled)
	}
	return fallback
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

// shutdown queues the held numeric values and makes one last flush, so that a restart does not leave writes in the queue
// that the network could take now. A held value lives in memory only, so the runner queues it first, even when it does not flush.
func (r *runner) shutdown() {
	if r.synced {
		r.o.Engine.EmitAllHeld()
	}
	if time.Now().Before(r.pausedUntil) || !r.ready() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownFlush)
	defer cancel()
	if _, err := r.o.Publisher.Flush(ctx); err != nil {
		r.log.Info("the last flush did not finish: the queue keeps the writes", "error", err)
	}
}
