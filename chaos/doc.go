// Package chaos runs whole clusters in one process, three metadata
// replicas and up to five storage nodes, each with its heartbeats, repair
// worker and scrubber, and tests them against dead nodes, rot, joins, and
// all of these at once during uploads. It has only tests.
package chaos
