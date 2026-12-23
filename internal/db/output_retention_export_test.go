package db

// Test-only exports of the retention and sweep queries, for the plan check of
// the external db_test package.

// The sweep and retention selections, as the store runs them.
const (
	ExpiredFinishedSQLForTest = expiredFinishedSQL
	ExpiredLostSQLForTest     = expiredLostSQL
	OpenCommandsSQLForTest    = openCommandsSQL
)
