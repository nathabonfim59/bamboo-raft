//go:build !bbraft_mutation_nomlock

package memhelper

import "testing"

// TestMutationNoMlockOffInNormalBuild: a build without the scan test's
// mutation tag (every build of bbraft-node, make check) keeps the helper's
// mlockall.
func TestMutationNoMlockOffInNormalBuild(t *testing.T) {
	if mutationNoMlock {
		t.Fatal("mutationNoMlock is on in a build without -tags bbraft_mutation_nomlock")
	}
}
