//go:build bbraft_mutation_nomlock

package node

// scanNoMlockBuild: this test binary's memory helper skips mlockall (see
// phase5_scan_tag_off_test.go).
const scanNoMlockBuild = true
