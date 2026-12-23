package nbd

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"
)

// nbdsrvFuzz runs one server connection against input on a net.Pipe. With
// requests set, input follows a complete NBD_OPT_GO handshake that negotiates
// structured replies when structured is set. The connection must end and the
// goroutine must return.
func nbdsrvFuzz(t *testing.T, input []byte, requests, structured bool) {
	t.Helper()
	const size = 64 << 10
	client, server := net.Pipe()
	cfg := serverConfig{
		name:             "lazy",
		maxInFlight:      4,
		handshakeTimeout: 500 * time.Millisecond,
		log:              slog.New(slog.DiscardHandler),
	}
	exp := &nbdsrvMemExport{data: make([]byte, size)}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		serveConn(ctx, server, size, exp, cfg)
	}()
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		_, _ = io.Copy(io.Discard, client)
	}()

	data := input
	if requests {
		data = append(nbdsrvFuzzHandshake(structured), input...)
	}
	_ = client.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = client.Write(data) // The server may close early; that is fine.
	_ = client.Close()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("server connection goroutine did not end")
	}
	<-drained
}

// nbdsrvFuzzHandshake returns client flags, an optional
// NBD_OPT_STRUCTURED_REPLY, and a well-formed NBD_OPT_GO for the "lazy"
// export.
func nbdsrvFuzzHandshake(structured bool) []byte {
	b := binary.BigEndian.AppendUint32(nil, flagCFixedNewstyle|flagCNoZeroes)
	if structured {
		b = binary.BigEndian.AppendUint64(b, magicIHaveOpt)
		b = binary.BigEndian.AppendUint32(b, optStructuredReply)
		b = binary.BigEndian.AppendUint32(b, 0)
	}
	payload := nbdsrvEncGo("lazy", infoExport, infoBlockSize)
	b = binary.BigEndian.AppendUint64(b, magicIHaveOpt)
	b = binary.BigEndian.AppendUint32(b, optGo)
	b = binary.BigEndian.AppendUint32(b, uint32(len(payload)))
	return append(b, payload...)
}

// nbdsrvFuzzRequest encodes one request header and payload.
func nbdsrvFuzzRequest(cmd, flags uint16, cookie, off uint64, length uint32, payload []byte) []byte {
	var h [requestHeaderLength]byte
	binary.BigEndian.PutUint32(h[0:], magicRequest)
	binary.BigEndian.PutUint16(h[4:], flags)
	binary.BigEndian.PutUint16(h[6:], cmd)
	binary.BigEndian.PutUint64(h[8:], cookie)
	binary.BigEndian.PutUint64(h[16:], off)
	binary.BigEndian.PutUint32(h[24:], length)
	return append(h[:], payload...)
}

// FuzzServerHandshake feeds arbitrary bytes as the client side of the
// handshake: the server must not panic and the connection goroutine must end.
func FuzzServerHandshake(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 3})
	f.Add(binary.BigEndian.AppendUint32(nil, flagCFixedNewstyle|flagCNoZeroes))
	f.Add(nbdsrvFuzzHandshake(false))
	f.Add(nbdsrvFuzzHandshake(true))
	f.Add(nbdsrvFuzzHandshake(false)[:10])
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, input []byte) {
		nbdsrvFuzz(t, input, false, false)
	})
}

// FuzzServerRequests does a valid handshake and then feeds arbitrary request
// bytes in either reply mode: the server must not panic and the connection
// goroutine must end.
func FuzzServerRequests(f *testing.F) {
	f.Add(false, []byte{})
	f.Add(false, nbdsrvFuzzRequest(cmdRead, 0, 1, 0, 512, nil))
	f.Add(true, nbdsrvFuzzRequest(cmdRead, 0, 1, 0, 512, nil))
	f.Add(true, nbdsrvFuzzRequest(cmdRead, cmdFlagDF, 1, 0, 512, nil))
	f.Add(false, nbdsrvFuzzRequest(cmdRead, cmdFlagDF, 1, 0, 512, nil))
	f.Add(false, nbdsrvFuzzRequest(cmdWrite, 0, 1, 0, 8, make([]byte, 8)))
	f.Add(true, nbdsrvFuzzRequest(cmdWrite, 0, 1, 0, 8, make([]byte, 8)))
	f.Add(false, nbdsrvFuzzRequest(cmdRead, 0, 1, 0, 0xffffffff, nil))
	f.Add(true, nbdsrvFuzzRequest(cmdRead, 0, 1, 0, 0xffffffff, nil))
	f.Add(false, make([]byte, requestHeaderLength))
	f.Fuzz(func(t *testing.T, structured bool, input []byte) {
		nbdsrvFuzz(t, input, true, structured)
	})
}
