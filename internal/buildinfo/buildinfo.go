// SPDX-License-Identifier: AGPL-3.0-or-later

// Package buildinfo exposes version metadata injected at build time.
package buildinfo

import "fmt"

var (
	// Version is the release version, overridden with -ldflags.
	Version = "dev"
	// Commit is the source revision, overridden with -ldflags.
	Commit = "none"
	// Date is the build timestamp, overridden with -ldflags.
	Date = "unknown"
)

// String returns a human-readable build description.
func String() string {
	return fmt.Sprintf("icode-platform %s (commit %s, built %s)", Version, Commit, Date)
}
