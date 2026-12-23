//go:build bbraft_mutation_nomlock

package memhelper

// mutationNoMlock: this is the scan test's mutation build, whose helper does
// not lock its memory (see mutation_off.go). Never build bbraft-node with
// this tag.
const mutationNoMlock = true
