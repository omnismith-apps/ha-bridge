package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/omnismith-apps/go-kit/omni"
	"github.com/omnismith-apps/go-kit/schema"

	"github.com/omnismith-apps/ha-bridge/internal/catalog"
	"github.com/omnismith-apps/ha-bridge/internal/config"
)

// appName is the product name in the User-Agent of the Omnismith client.
const appName = "ha-bridge"

// newClient makes the Omnismith client. It performs no network I/O.
func newClient(cfg config.Config, version string) (*omni.Client, error) {
	return omni.New(omni.Settings{
		BaseURL: cfg.BaseURL, Token: cfg.OmniToken, ProjectID: cfg.ProjectID,
		Retries: omni.DefaultRetries, AppName: appName, Version: version,
	})
}

// runSchema runs "schema plan" or "schema apply".
func runSchema(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	if len(args) != 1 || (args[0] != "plan" && args[0] != "apply") {
		fmt.Fprintf(stderr, "schema: expected plan or apply\n%s", usage)
		return ExitUsage
	}
	cfg, err := config.Load(getenv)
	if err != nil {
		return fail(stderr, err)
	}
	c, err := newClient(cfg, Version)
	if err != nil {
		return fail(stderr, err)
	}
	cur, err := c.ReadSchema(ctx)
	if err != nil {
		return fail(stderr, err)
	}
	if args[0] == "plan" {
		plan := schema.Diff(catalog.Desired(), cur)
		fmt.Fprint(stdout, plan.Text())
		switch {
		case len(plan.Conflicts) > 0:
			return ExitError
		case !plan.Empty():
			return ExitPending
		}
		return ExitOK
	}
	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
	res, err := schema.Apply(ctx, c, catalog.Desired(), cur, log)
	if err != nil {
		var ce *schema.ConflictError
		if errors.As(err, &ce) {
			fmt.Fprintln(stderr, "The project has attributes of another kind. Fix them in Omnismith. The command schema apply never changes the kind of an attribute.")
		}
		return fail(stderr, err)
	}
	fmt.Fprintf(stdout, "schema apply: %d actions done\n", len(res.Done))
	return ExitOK
}

// fail prints an error and returns ExitError.
func fail(stderr io.Writer, err error) int {
	fmt.Fprintln(stderr, "error:", explain(err))
	return ExitError
}

// explain adds guidance to the well-known API errors.
func explain(err error) error {
	switch {
	case errors.Is(err, omni.ErrUnauthorized):
		return fmt.Errorf("check %s: %w", config.EnvOmniToken, err)
	case errors.Is(err, omni.ErrNoProject), errors.Is(err, omni.ErrProjectDeny):
		return fmt.Errorf("check %s: %w", config.EnvProjectID, err)
	case errors.Is(err, omni.ErrStaleGrant):
		return fmt.Errorf("create a new access token for this project: %w", err)
	}
	return err
}
