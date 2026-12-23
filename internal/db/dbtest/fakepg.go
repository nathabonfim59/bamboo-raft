package dbtest

import (
	"crypto/tls"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
)

// Column types of the rows a FakePostgres returns.
const (
	fakeOIDBool = 16
	fakeOIDInt8 = 20
)

// FakePostgres is a loopback server that speaks just enough of the
// PostgreSQL protocol for a store to connect and start its migrations, or to
// be refused. It needs no database, so a test can choose every byte of a
// failure. It understands the simple query protocol only: connect with
// default_query_exec_mode=simple_protocol.
type FakePostgres struct {
	// Refuse, when set, answers every connection instead of accepting it.
	Refuse *pgproto3.ErrorResponse
	// TLS, when set, accepts TLS requests with it. Without it the server
	// answers that it has no TLS.
	TLS *tls.Config
	// Applied are the migration versions the database says it has.
	Applied []int64
	// Answer, when set, sees every statement first. A response fails the
	// statement, hangup closes the connection without one, and neither
	// leaves the statement to the server, which accepts it. It is called
	// from one goroutine per connection.
	Answer func(sql string) (failure *pgproto3.ErrorResponse, hangup bool)
}

// Start serves f on a loopback port until the test ends and returns its
// host:port.
func (f FakePostgres) Start(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("dbtest: fake postgres: %v", err)
	}
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		conns  []net.Conn
		closed bool
	)
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		closed = true
		for _, conn := range conns {
			conn.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			if closed {
				conn.Close()
			}
			conns = append(conns, conn)
			mu.Unlock()
			wg.Go(func() {
				defer conn.Close()
				f.serve(conn)
			})
		}
	})
	return ln.Addr().String()
}

// serve answers one connection until either side ends it.
func (f FakePostgres) serve(conn net.Conn) {
	backend := pgproto3.NewBackend(conn, conn)
	for started := false; !started; {
		msg, err := backend.ReceiveStartupMessage()
		if err != nil {
			return
		}
		switch msg.(type) {
		case *pgproto3.SSLRequest:
			if f.TLS == nil {
				if _, err := conn.Write([]byte("N")); err != nil {
					return
				}
				continue
			}
			if _, err := conn.Write([]byte("S")); err != nil {
				return
			}
			conn = tls.Server(conn, f.TLS)
			backend = pgproto3.NewBackend(conn, conn)
		case *pgproto3.StartupMessage:
			started = true
		default:
			return
		}
	}
	if f.Refuse != nil {
		backend.Send(f.Refuse)
		_ = backend.Flush() // the client may already be gone
		return
	}
	status := byte('I')
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: status})
	for {
		if err := backend.Flush(); err != nil {
			return
		}
		msg, err := backend.Receive()
		if err != nil {
			return
		}
		query, ok := msg.(*pgproto3.Query)
		if !ok {
			return
		}
		var failure *pgproto3.ErrorResponse
		if f.Answer != nil {
			var hangup bool
			if failure, hangup = f.Answer(query.String); hangup {
				return
			}
		}
		if failure != nil {
			if status == 'T' {
				status = 'E'
			}
			backend.Send(failure)
		} else {
			status = f.accept(backend, query.String, status)
		}
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: status})
	}
}

// accept answers a statement that succeeds, with the rows goose's own
// queries need, and returns the new transaction status.
func (f FakePostgres) accept(backend *pgproto3.Backend, sql string, status byte) byte {
	rows := func(oids []uint32, values ...[]string) {
		fields := make([]pgproto3.FieldDescription, len(oids))
		for i, oid := range oids {
			fields[i] = pgproto3.FieldDescription{Name: []byte("c" + strconv.Itoa(i)), DataTypeOID: oid, DataTypeSize: -1, TypeModifier: -1}
		}
		backend.Send(&pgproto3.RowDescription{Fields: fields})
		for _, value := range values {
			row := make([][]byte, len(value))
			for i, column := range value {
				row[i] = []byte(column)
			}
			backend.Send(&pgproto3.DataRow{Values: row})
		}
		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT " + strconv.Itoa(len(values)))})
	}
	lower := strings.ToLower(strings.TrimSpace(sql))
	switch {
	case strings.HasPrefix(lower, "begin"):
		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
		return 'T'
	case strings.HasPrefix(lower, "commit"), strings.HasPrefix(lower, "rollback"):
		tag, _, _ := strings.Cut(strings.ToUpper(lower), " ")
		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
		return 'I'
	case strings.HasPrefix(lower, "select exists"), strings.HasPrefix(lower, "select pg_"):
		rows([]uint32{fakeOIDBool}, []string{"t"})
	case strings.HasPrefix(lower, "select version_id, is_applied"):
		values := [][]string{}
		for _, version := range f.Applied {
			values = append(values, []string{strconv.FormatInt(version, 10), "t"})
		}
		rows([]uint32{fakeOIDInt8, fakeOIDBool}, values...)
	case strings.HasPrefix(lower, "select version_id"):
		values := [][]string{}
		for _, version := range f.Applied {
			values = append(values, []string{strconv.FormatInt(version, 10)})
		}
		rows([]uint32{fakeOIDInt8}, values...)
	default:
		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("OK")})
	}
	return status
}
