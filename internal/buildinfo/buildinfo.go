// Package buildinfo says which build a binary is. The release build sets
// Version, Commit and Date with -ldflags; a build from a checkout falls back
// to what the Go toolchain recorded.
package buildinfo

import (
	"fmt"
	"runtime/debug"
)

var (
	Version = "dev"
	Commit  = ""
	Date    = ""
)

// String is the one line a binary prints for --version.
func String(name string) string {
	commit, date := Commit, Date
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			switch {
			case s.Key == "vcs.revision" && commit == "":
				commit = s.Value
			case s.Key == "vcs.time" && date == "":
				date = s.Value
			}
		}
	}
	if len(commit) > 12 {
		commit = commit[:12]
	}
	out := name + " " + Version
	switch {
	case commit != "" && date != "":
		out += fmt.Sprintf(" (%s, %s)", commit, date)
	case commit != "":
		out += fmt.Sprintf(" (%s)", commit)
	}
	return out
}
