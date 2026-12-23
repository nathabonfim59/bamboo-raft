package guest

// helperRaceEnv ends a file helper at once. A program built with -race sleeps
// for a second when it exits, and every file operation is one helper. Races in
// a helper are still reported and still change its exit code.
const helperRaceEnv = "GORACE=atexit_sleep_ms=0"

// SkipHelperExitSleep applies [helperRaceEnv] to the file helpers of s, which
// get a fixed environment. Call it before the first RPC.
func SkipHelperExitSleep(s *Service) {
	if files, ok := s.files.(*helperFiles); ok {
		files.extraEnv = append(files.extraEnv, helperRaceEnv)
	}
}
