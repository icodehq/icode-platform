// SPDX-License-Identifier: AGPL-3.0-or-later

// Command icoded is the single binary for the iCode Platform control plane
// and worker daemons (api, worker, maintenance, migrate).
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/icodehq/icode-platform/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(cli.Run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}
