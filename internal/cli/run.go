package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/omnismith-apps/go-kit/omni"
	"github.com/omnismith-apps/go-kit/schema"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/config"
	"github.com/omnismith-apps/ha-bridge/internal/engine"
	"github.com/omnismith-apps/ha-bridge/internal/hass"
	"github.com/omnismith-apps/ha-bridge/internal/publish"
	"github.com/omnismith-apps/ha-bridge/internal/queue"
	"github.com/omnismith-apps/ha-bridge/internal/selection"
	"github.com/omnismith-apps/ha-bridge/internal/siteid"
)

const (
	// addonCoreUUIDPath is the file with the id of the Home Assistant installation. The add-on maps it read-only.
	addonCoreUUIDPath = "/homeassistant/.storage/core.uuid"
	// queueLimit is the most items in the queue file.
	queueLimit = 100000
	// defaultSchemaRetry is the first wait before a new try to check the schema.
	defaultSchemaRetry = 5 * time.Second
	maxSchemaRetry     = time.Minute
	// snapshotTimeout limits the wait for Home Assistant in a dry run.
	snapshotTimeout = 30 * time.Second
)

// schemaRetry is the first wait before a new try to check the schema. Tests change it.
var schemaRetry = defaultSchemaRetry

// runRun runs the command "run".
func runRun(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dryRun := fs.Bool("dry-run", false, "print the records and write nothing")
	if err := fs.Parse(args); err != nil {
		fmt.Fprintf(stderr, "run: %v\n%s", err, usage)
		return ExitUsage
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "run: unexpected argument %q\n%s", fs.Arg(0), usage)
		return ExitUsage
	}
	load := config.Load
	if *dryRun {
		load = config.LoadDryRun
	}
	cfg, err := load(getenv)
	if err == nil {
		err = cfg.CheckHome()
	}
	rules := selection.Rules{Include: cfg.Include, Exclude: cfg.Exclude}
	if err == nil {
		err = rules.Validate()
	}
	if err != nil {
		return fail(stderr, err)
	}
	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	coreUUID := ""
	if cfg.Mode == config.ModeAddon {
		coreUUID = addonCoreUUIDPath
	}
	if *dryRun {
		return dryRunCommand(ctx, cfg, rules, coreUUID, stdout, stderr, log)
	}

	siteID, err := siteid.Resolve(coreUUID, cfg.DataDir)
	if err != nil {
		return fail(stderr, err)
	}
	q, err := queue.Open(filepath.Join(cfg.DataDir, "queue.db"), queueLimit)
	if err != nil {
		return fail(stderr, err)
	}
	defer func() { _ = q.Close() }()
	// The memory of the queue file belongs to one project. Another project starts with an empty memory.
	reset, err := q.BindScope(scope(cfg))
	if err != nil {
		return fail(stderr, err)
	}
	if reset {
		log.Info("the Omnismith project changed: the add-on forgets what it knew about the records")
	}
	c, err := newClient(cfg, Version)
	if err != nil {
		return fail(stderr, err)
	}
	ids, err := publish.NewStoredIDs(q)
	if err != nil {
		return fail(stderr, err)
	}
	log.Info("ha-bridge starts", "version", Version, "mode", modeName(cfg.Mode), "sample_interval", cfg.SampleInterval, "min_point_gap", cfg.MinPointGap, "flush_interval", cfg.FlushInterval)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The runner reads Home Assistant and queues from the start. The publisher waits for the schema check.
	// The check runs in the background and tries again while Omnismith does not answer.
	var ready atomic.Bool
	schemaDone := make(chan error, 1)
	go func() {
		err := ensureSchema(ctx, c, log)
		if err == nil {
			ready.Store(true)
		}
		schemaDone <- err
	}()
	eng := engine.New(engine.Options{
		SiteID: siteID, SiteName: cfg.SiteName, AddonVersion: Version, Rules: rules,
		Queue: q, IDs: ids, Reader: c, Memory: q, MinPointGap: cfg.MinPointGap, Log: log,
	})
	runDone := make(chan error, 1)
	go func() {
		runDone <- engine.Run(ctx, engine.RunnerOptions{
			Engine: eng, Client: hass.Dial(ctx, cfg.HAURL, cfg.HAToken, log), Publisher: publish.New(q, c, ids, log), Queue: q,
			SampleInterval: cfg.SampleInterval, FlushInterval: cfg.FlushInterval, Ready: ready.Load, Log: log,
		})
	}()
	for {
		select {
		case err := <-schemaDone:
			schemaDone = nil // a nil channel blocks forever: the check ends once
			if err != nil && ctx.Err() == nil {
				// A conflict or a refused token: no retry can fix it.
				cancel()
				<-runDone
				return fail(stderr, err)
			}
		case err := <-runDone:
			cancel()
			if schemaDone != nil {
				<-schemaDone // the check ends at once: its context is done. Wait, so that it writes no log line after the return.
			}
			if errors.Is(err, hass.ErrAuth) {
				err = fmt.Errorf("check %s: %w", config.EnvHAToken, err)
			}
			if err != nil {
				return fail(stderr, err)
			}
			return ExitOK
		}
	}
}

// scope identifies the Omnismith project that the add-on writes to. It is a hash, so that the memory file holds no project id.
func scope(cfg config.Config) string {
	sum := sha256.Sum256([]byte(strings.TrimRight(cfg.BaseURL, "/") + "\n" + cfg.ProjectID))
	return hex.EncodeToString(sum[:])
}

func modeName(m config.Mode) string {
	if m == config.ModeAddon {
		return "add-on"
	}
	return "standalone"
}

// ensureSchema checks the schema in the project and creates what is missing.
// It tries again after a network error, because the site can start before its
// internet link works. A conflict or a refused token ends it at once.
func ensureSchema(ctx context.Context, c *omni.Client, log *slog.Logger) error {
	wait := schemaRetry
	for {
		err := trySchema(ctx, c, log)
		if err == nil {
			return nil
		}
		var ce *schema.ConflictError
		var api *omni.APIError
		if ctx.Err() != nil || errors.As(err, &ce) || (errors.As(err, &api) && api.Status < 500 && api.Status != 429 && api.Status != 408) {
			return err
		}
		log.Warn("cannot check the schema in Omnismith yet", "error", err, "retry_in", wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait = min(wait*2, maxSchemaRetry)
	}
}

func trySchema(ctx context.Context, c *omni.Client, log *slog.Logger) error {
	cur, err := c.ReadSchema(ctx)
	if err != nil {
		return err
	}
	plan := schema.Diff(catalog.Desired(), cur)
	if len(plan.Conflicts) > 0 {
		return &schema.ConflictError{Conflicts: plan.Conflicts}
	}
	if len(plan.Actions) == 0 {
		return nil
	}
	log.Info("the project needs the schema of ha-bridge", "actions", len(plan.Actions))
	_, err = schema.Apply(ctx, c, catalog.Desired(), cur, log)
	return err
}

// dryRunCommand prints what ha-bridge would create. It writes nothing to Omnismith and keeps no file.
func dryRunCommand(ctx context.Context, cfg config.Config, rules selection.Rules, coreUUID string, stdout, stderr io.Writer, log *slog.Logger) int {
	snap, err := readSnapshot(ctx, cfg, log)
	if err != nil {
		return fail(stderr, err)
	}
	siteID, ok := siteid.Lookup(coreUUID, cfg.DataDir)
	if !ok {
		siteID = "SITE_ID"
	}
	lines, selected, low, high := engine.Plan(engine.Options{SiteID: siteID, SiteName: cfg.SiteName, AddonVersion: Version, Rules: rules, MinPointGap: cfg.MinPointGap}, snap, cfg.SampleInterval)
	for _, l := range lines {
		fmt.Fprintf(stdout, "%s %s %s\n", l.Template, l.Key, l.Name)
	}
	fmt.Fprintf(stdout, "\nselected entities: %d\nestimated metric points per month: %d to %d\n", selected, low, high)
	return ExitOK
}

// readSnapshot connects to Home Assistant, reads one snapshot and disconnects.
func readSnapshot(ctx context.Context, cfg config.Config, log *slog.Logger) (hass.Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, snapshotTimeout)
	defer cancel()
	client := hass.Dial(ctx, cfg.HAURL, cfg.HAToken, log)
	events := make(chan hass.Event, 16)
	done := make(chan error, 1)
	go func() { done <- client.Run(ctx, events) }()
	defer func() {
		cancel()
		<-done
	}()
	for {
		select {
		case ev := <-events:
			if ev.Type == hass.EventReconnected {
				return client.Snapshot(ctx)
			}
		case err := <-done:
			if errors.Is(err, hass.ErrAuth) {
				return hass.Snapshot{}, fmt.Errorf("check %s: %w", config.EnvHAToken, err)
			}
			return hass.Snapshot{}, err
		case <-ctx.Done():
			return hass.Snapshot{}, fmt.Errorf("no answer from Home Assistant at %s within %s", cfg.HAURL, snapshotTimeout)
		}
	}
}
