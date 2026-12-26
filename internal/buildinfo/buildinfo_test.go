// SPDX-License-Identifier: AGPL-3.0-or-later

package buildinfo

import "testing"

func TestStringIncludesBuildFields(t *testing.T) {
	oldVersion, oldCommit, oldDate := Version, Commit, Date
	t.Cleanup(func() {
		Version, Commit, Date = oldVersion, oldCommit, oldDate
	})
	Version, Commit, Date = "1.2.3", "abc123", "2026-01-01"
	got := String()
	for _, want := range []string{"1.2.3", "abc123", "2026-01-01"} {
		if !contains(got, want) {
			t.Errorf("String() = %q, want substring %q", got, want)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
