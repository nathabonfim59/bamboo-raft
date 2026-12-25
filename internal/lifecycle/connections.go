package lifecycle

// What a worker with the default options holds outside its store's pool. The
// install's connection check counts these
// (infra/ansible/roles/bbraft_server/files/connections.json), and a test of
// internal/server holds that file to them.
const (
	// JobListeners is the number of connections [Worker.Run] listens for jobs
	// on: one for the main loops and one for the environment loop.
	JobListeners = 2

	// reaperGuards and deletionGuards: [Worker.ReapOnce] and the deletion
	// steps each work one sandbox at a time.
	reaperGuards   = 1
	deletionGuards = 1
)

// GuardConnections returns the most sandbox guards a worker holds at once, a
// connection each: every job worker, every start that gave its worker back,
// every environment job, every setup script look, the reaper and a deletion
// step.
func GuardConnections() int {
	return DefaultWorkers + maxCloningStarts + DefaultEnvironmentWorkers + setupGuards +
		reaperGuards + deletionGuards
}
