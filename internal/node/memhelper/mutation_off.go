//go:build !bbraft_mutation_nomlock

package memhelper

// mutationNoMlock is false in every build but the scan test's mutation
// binary (go test -c -tags bbraft_mutation_nomlock ./internal/node), whose
// helper skips mlockall so TestKVMMemoryScan can show that its swap search
// finds the key of an unlocked helper. The helper has an empty environment
// and a fixed command line, so a build tag is the only switch: nothing at
// run time can turn the lock off in a normal build.
const mutationNoMlock = false
