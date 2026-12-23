package db

import "testing"

// TestSetsPoolMaxConns: the driver's own reading of the string decides, so the
// forms below all agree with what pgxpool.ParseConfig would apply. No fixture
// holds a password.
func TestSetsPoolMaxConns(t *testing.T) {
	tests := []struct {
		name string
		conn string
		want bool
	}{
		{"url", "postgres://db.example.test/app", false},
		{"url with other parameters", "postgres://db.example.test/app?sslmode=disable", false},
		{"url with it", "postgres://db.example.test/app?pool_max_conns=5", true},
		{"url with it among others", "postgresql://db.example.test/app?sslmode=disable&pool_max_conns=12", true},
		{"url with pool_min_conns only", "postgres://db.example.test/app?pool_min_conns=2", false},
		{"keyword form", "host=db.example.test dbname=app", false},
		{"keyword form with it", "host=db.example.test dbname=app pool_max_conns=7", true},
		{"keyword form first", "pool_max_conns=7 host=db.example.test", true},
		{"keyword form with spaces around the sign", "host=db.example.test pool_max_conns = 5", true},
		{"keyword form quoted", "host=db.example.test pool_max_conns='5'", true},
		{"keyword form with pool_min_conns only", "host=db.example.test pool_min_conns=1", false},
		{"text in the database name", "postgres://db.example.test/pool_max_conns", false},
		{"text in a value", "postgres://db.example.test/app?application_name=pool_max_conns", false},
		{"text in a quoted keyword value", "host=db.example.test application_name='pool_max_conns=9'", false},
		{"empty", "", false},
		{"not a connection string", "postgres://db.example.test:notaport/app", false},
	}
	for _, tt := range tests {
		if got := setsPoolMaxConns(tt.conn); got != tt.want {
			t.Errorf("%s: setsPoolMaxConns(%q) = %v, want %v", tt.name, tt.conn, got, tt.want)
		}
	}
}
