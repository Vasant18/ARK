package buildinfo

import (
	"strings"
	"testing"
)

func TestStringNamesTheBinaryAndVersion(t *testing.T) {
	defer func(v, c, d string) { Version, Commit, Date = v, c, d }(Version, Commit, Date)
	Version, Commit, Date = "v1.2.3", "0123456789abcdef", "2026-01-02T03:04:05Z"
	got := String("ark")
	if got != "ark v1.2.3 (0123456789ab, 2026-01-02T03:04:05Z)" {
		t.Fatalf("got %q", got)
	}
}

func TestStringWithoutACommitIsJustNameAndVersion(t *testing.T) {
	defer func(v, c, d string) { Version, Commit, Date = v, c, d }(Version, Commit, Date)
	Version, Commit, Date = "v0.1.0", "", ""
	got := String("arknode")
	if !strings.HasPrefix(got, "arknode v0.1.0") {
		t.Fatalf("got %q", got)
	}
}
