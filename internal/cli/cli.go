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
`

// Run runs one command and returns its exit code.
func Run(_ context.Context, args []string, stdout, stderr io.Writer, _ func(string) string) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return ExitUsage
	}
	if args[0] == "version" {
		fmt.Fprintf(stdout, "ha-bridge %s\n", Version)
		return ExitOK
	}
	fmt.Fprintf(stderr, "unknown command %q\n%s", args[0], usage)
	return ExitUsage
}
