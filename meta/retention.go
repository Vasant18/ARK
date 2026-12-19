package meta

import (
	"fmt"
	"slices"
	"time"

	"github.com/Vasant18/vaultmesh/chunk"
)

// Keeps says which of a set's backups the policy's rules keep: the newest
// KeepLast; and for each of the newest KeepDaily days, KeepWeekly ISO weeks
// and KeepMonthly months that have a backup, the newest backup in it, all
// in UTC. A backup any rule keeps is kept. With no rule set, every backup
// is. Locks are another matter: retention forgets only what is unlocked.
func Keeps(bs []Backup, p Policy) map[chunk.Hash]bool {
	keep := map[chunk.Hash]bool{}
	if p.KeepLast == 0 && p.KeepDaily == 0 && p.KeepWeekly == 0 && p.KeepMonthly == 0 {
		for _, b := range bs {
			keep[b.ID] = true
		}
		return keep
	}
	newest := slices.Clone(bs)
	slices.SortStableFunc(newest, func(a, b Backup) int { return b.At.Compare(a.At) })
	for i, b := range newest {
		if i < p.KeepLast {
			keep[b.ID] = true
		}
	}
	bucket := func(n int, key func(time.Time) string) {
		seen := map[string]bool{}
		for _, b := range newest {
			k := key(b.At.UTC())
			if seen[k] {
				continue
			}
			if len(seen) == n {
				return
			}
			seen[k] = true
			keep[b.ID] = true
		}
	}
	bucket(p.KeepDaily, func(t time.Time) string { return t.Format(time.DateOnly) })
	bucket(p.KeepWeekly, func(t time.Time) string { y, w := t.ISOWeek(); return fmt.Sprint(y, "-", w) })
	bucket(p.KeepMonthly, func(t time.Time) string { return t.Format("2006-01") })
	return keep
}

// Expired is what retention would forget from the state now: backups no
// rule of their set's policy keeps, whose locks have ended.
func (s *State) Expired(now time.Time) []Backup {
	var out []Backup
	for set, p := range s.Policies {
		bs := s.BackupList(set)
		keep := Keeps(bs, *p)
		for _, b := range bs {
			if !keep[b.ID] && !now.Before(b.LockUntil) {
				out = append(out, b)
			}
		}
	}
	slices.SortFunc(out, func(a, b Backup) int { return a.At.Compare(b.At) })
	return out
}
