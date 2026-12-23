//go:build !bbraft_mutation_nomlock

package node

// scanNoMlockBuild reports whether this test binary was built with
// -tags bbraft_mutation_nomlock, whose memory helper skips mlockall
// (memhelper's mutationNoMlock). TestKVMMemoryScan's no-mlock mutation
// requires it, so a run without the tag fails instead of passing vacuously.
const scanNoMlockBuild = false
