// Command ha-bridge sends the state of a Home Assistant installation to an Omnismith project.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/omnismith-apps/ha-bridge/internal/cli"
)

// version is set at build time through -ldflags.
var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	cli.Version = version
	code := cli.Run(ctx, os.Args[1:], os.Stdout, os.Stderr, os.Getenv)
	stop()
	os.Exit(code)
}
