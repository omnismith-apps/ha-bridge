// Package cli implements the commands of ha-bridge.
package cli

import (
	"context"
	"fmt"
	"io"
)

// Version is the version of the binary. The main package sets it from the
// build flags.
var Version = "dev"

// Exit codes.
const (
	ExitOK      = 0
	ExitError   = 1
	ExitUsage   = 2 // unknown command or missing command
	ExitPending = 2 // schema plan: changes are pending
)

const usage = `usage:
  ha-bridge version
  ha-bridge schema plan    # exit 2 when changes are pending
  ha-bridge schema apply   # create what is missing, additive only
  ha-bridge run            # read Home Assistant and write to Omnismith
  ha-bridge run --dry-run  # print the records that run would create, write nothing
`

// Run runs one command and returns its exit code.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return ExitUsage
	}
	switch args[0] {
	case "version":
		fmt.Fprintf(stdout, "ha-bridge %s\n", Version)
		return ExitOK
	case "schema":
		return runSchema(ctx, args[1:], stdout, stderr, getenv)
	case "run":
		return runRun(ctx, args[1:], stdout, stderr, getenv)
	}
	fmt.Fprintf(stderr, "unknown command %q\n%s", args[0], usage)
	return ExitUsage
}
