package nbd

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// Export is the read-only disk a Server serves.
//
// ReadAt fills p with the bytes at off. The server guarantees that
// off+len(p) <= Size() and that len(p) is at most 32 MiB. It may call ReadAt
// concurrently from up to ServerOptions.MaxInFlight goroutines, which must
// therefore be safe to use in parallel. ctx ends when the connection closes or
// the server stops; ReadAt should return when it does. A non-nil error is
// reported to the client as EIO and the connection stays usable.
type Export interface {
	// Size returns the export's size in bytes, which must not be 0.
	Size() uint64
	// ReadAt fills p with the bytes at off.
	ReadAt(ctx context.Context, p []byte, off uint64) error
}

// ServerOptions configures Serve.
type ServerOptions struct {
	// Name is the export name clients must ask for. It is required and must
	// be valid UTF-8 of at most 4096 bytes.
	Name string
	// Allow, if set, runs on every accepted connection's SO_PEERCRED before
	// the handshake. A non-nil error closes the connection.
	Allow func(unix.Ucred) error
	// MaxInFlight is the number of requests one connection may have in
	// flight; the reader stops reading when that many are outstanding.
	// Zero uses the default of 16. The connection may allocate up to
	// MaxInFlight × 32 MiB of read buffers at once.
	MaxInFlight int
	// HandshakeTimeout bounds the greeting and the option loop of one
	// connection. Zero uses the default of 10 seconds.
	HandshakeTimeout time.Duration
	// MaxConns is the number of connections served at once; a connection
	// past it is closed right after accept. Zero uses the default of 4
	// (QEMU opens one, a few with multi-conn); at most 64. With
	// MaxInFlight it bounds the server's read buffers to
	// MaxConns × MaxInFlight × 32 MiB.
	MaxConns int
	// OnOpen, if set, runs each time a connection completes the handshake,
	// before its first request is read: a client has the export open. It
	// must not block.
	OnOpen func()
	// Log receives connection-level diagnostics; it is required.
	Log *slog.Logger
}

const (
	defaultServerHandshakeWindow = 10 * time.Second
	defaultServerConns           = 4
	maxServerConns               = 64
)

// serverTransmissionFlags is advertised to every client: read-only, and
// several connections may serve the same export.
const serverTransmissionFlags = tflagHasFlags | tflagReadOnly | tflagCanMultiConn

// errServerAbort reports that the client sent NBD_OPT_ABORT, which closes the
// connection without an error.
var errServerAbort = errors.New("nbd: client aborted the handshake")

// Serve accepts connections on ln and serves exp read-only until ctx ends,
// then closes ln and every connection and waits for all goroutines. It
// returns nil on ctx end or when ln is closed, else the accept error. exp and
// opts.Log are required.
//
// Serve speaks fixed newstyle with simple replies. A client that negotiates
// NBD_OPT_STRUCTURED_REPLY gets one NBD_REPLY_TYPE_OFFSET_DATA chunk with the
// done flag per read, and one NBD_REPLY_TYPE_ERROR chunk with the done flag per
// error. In that mode NBD_CMD_FLAG_DF is accepted on a read, since a read is
// always answered with a single chunk; every other flag, and DF without
// structured replies, is EINVAL. Meta contexts and the other options the
// server does not implement are refused with NBD_REP_ERR_UNSUP.
func Serve(ctx context.Context, ln *net.UnixListener, exp Export, opts ServerOptions) error {
	if ln == nil {
		return errors.New("nbd: serve: nil listener")
	}
	if exp == nil {
		return errors.New("nbd: serve: nil export")
	}
	if opts.Log == nil {
		return errors.New("nbd: serve: nil logger")
	}
	if err := validateName("export name", opts.Name, false); err != nil {
		return err
	}
	maxInFlight := opts.MaxInFlight
	switch {
	case maxInFlight < 0:
		return fmt.Errorf("nbd: serve %q: negative MaxInFlight %d", opts.Name, maxInFlight)
	case maxInFlight == 0:
		maxInFlight = defaultServerInFlight
	case maxInFlight > maxServerInFlight:
		return fmt.Errorf("nbd: serve %q: MaxInFlight %d, at most %d", opts.Name, maxInFlight, maxServerInFlight)
	}
	handshakeTimeout := opts.HandshakeTimeout
	switch {
	case handshakeTimeout < 0:
		return fmt.Errorf("nbd: serve %q: negative HandshakeTimeout %s", opts.Name, handshakeTimeout)
	case handshakeTimeout == 0:
		handshakeTimeout = defaultServerHandshakeWindow
	}
	maxConns := opts.MaxConns
	switch {
	case maxConns < 0:
		return fmt.Errorf("nbd: serve %q: negative MaxConns %d", opts.Name, maxConns)
	case maxConns == 0:
		maxConns = defaultServerConns
	case maxConns > maxServerConns:
		return fmt.Errorf("nbd: serve %q: MaxConns %d, at most %d", opts.Name, maxConns, maxServerConns)
	}
	size := exp.Size()
	if size == 0 {
		return fmt.Errorf("nbd: serve %q: export size is 0", opts.Name)
	}
	cfg := serverConfig{
		name:             opts.Name,
		maxInFlight:      maxInFlight,
		handshakeTimeout: handshakeTimeout,
		onOpen:           opts.OnOpen,
		log:              opts.Log,
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		connMu sync.Mutex
		conns  = make(map[*net.UnixConn]struct{})
		wg     sync.WaitGroup
	)
	stop := context.AfterFunc(runCtx, func() { _ = ln.Close() })
	var acceptErr error
	for {
		conn, err := ln.AcceptUnix()
		if err != nil {
			if runCtx.Err() != nil || errors.Is(err, net.ErrClosed) {
				break
			}
			acceptErr = fmt.Errorf("nbd: serve %q: accept: %w", opts.Name, err)
			break
		}
		cred, err := peerCredential(conn)
		if err != nil {
			opts.Log.Warn("nbd: peer credentials unavailable", "export", opts.Name, "error", err)
			_ = conn.Close()
			continue
		}
		if opts.Allow != nil {
			if err := opts.Allow(cred); err != nil {
				opts.Log.Debug("nbd: refused peer", "export", opts.Name, "uid", cred.Uid, "gid", cred.Gid, "error", err)
				_ = conn.Close()
				continue
			}
		}
		connMu.Lock()
		full := len(conns) >= maxConns
		if !full {
			conns[conn] = struct{}{}
		}
		connMu.Unlock()
		if full {
			opts.Log.Warn("nbd: refused connection past the limit", "export", opts.Name, "uid", cred.Uid, "max_conns", maxConns)
			_ = conn.Close()
			continue
		}
		wg.Go(func() {
			serveConn(runCtx, conn, size, exp, cfg)
			connMu.Lock()
			delete(conns, conn)
			connMu.Unlock()
		})
	}
	stop()
	cancel()
	connMu.Lock()
	for conn := range conns {
		_ = conn.Close()
	}
	connMu.Unlock()
	wg.Wait()
	return acceptErr
}

// serverConfig is the validated, per-server part of ServerOptions.
type serverConfig struct {
	name             string
	maxInFlight      int
	handshakeTimeout time.Duration
	onOpen           func()
	log              *slog.Logger
}

// peerCredential returns the SO_PEERCRED identity of a connected unix socket.
func peerCredential(conn *net.UnixConn) (unix.Ucred, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return unix.Ucred{}, fmt.Errorf("peer credential: %w", err)
	}
	var (
		cred    *unix.Ucred
		credErr error
	)
	if err := raw.Control(func(fd uintptr) {
		cred, credErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return unix.Ucred{}, fmt.Errorf("peer credential: %w", err)
	}
	if credErr != nil {
		return unix.Ucred{}, fmt.Errorf("peer credential: %w", credErr)
	}
	if cred == nil {
		return unix.Ucred{}, errors.New("peer credential: no credentials")
	}
	return *cred, nil
}

// serveConn runs the handshake and transmission phase of one connection.
func serveConn(parent context.Context, conn net.Conn, size uint64, exp Export, cfg serverConfig) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	defer conn.Close()

	br := bufio.NewReaderSize(conn, 64<<10)
	if err := conn.SetDeadline(time.Now().Add(cfg.handshakeTimeout)); err != nil {
		cfg.log.Debug("nbd: set handshake deadline", "export", cfg.name, "error", err)
		return
	}
	structured, err := serverHandshake(br, conn, cfg.name, size)
	if err != nil {
		if !errors.Is(err, errServerAbort) {
			cfg.log.Debug("nbd: handshake failed", "export", cfg.name, "error", err)
		}
		return
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		cfg.log.Debug("nbd: clear handshake deadline", "export", cfg.name, "error", err)
		return
	}
	if cfg.onOpen != nil {
		cfg.onOpen()
	}
	serveTransmission(ctx, cancel, br, conn, size, exp, cfg, structured)
}

// serverHandshake runs the fixed newstyle greeting and option loop up to the
// request that enters the transmission phase. It reports whether the client
// negotiated structured replies.
func serverHandshake(br *bufio.Reader, w io.Writer, name string, size uint64) (structured bool, err error) {
	greeting := binary.BigEndian.AppendUint64(nil, magicNBD)
	greeting = binary.BigEndian.AppendUint64(greeting, magicIHaveOpt)
	greeting = binary.BigEndian.AppendUint16(greeting, flagFixedNewstyle|flagNoZeroes)
	if _, err := w.Write(greeting); err != nil {
		return false, fmt.Errorf("send greeting: %w", err)
	}
	var clientFlags [4]byte
	if _, err := io.ReadFull(br, clientFlags[:]); err != nil {
		return false, fmt.Errorf("read client flags: %w", err)
	}
	flags := binary.BigEndian.Uint32(clientFlags[:])
	if flags&flagCFixedNewstyle == 0 {
		return false, fmt.Errorf("%w: client does not speak fixed newstyle", ErrProtocol)
	}
	if unknown := flags &^ uint32(flagCFixedNewstyle|flagCNoZeroes); unknown != 0 {
		return false, fmt.Errorf("%w: unknown client flags %#x", ErrProtocol, unknown)
	}
	noZeroes := flags&flagCNoZeroes != 0

	for range maxServerOptions {
		opt, data, tooBig, err := readServerOption(br)
		if err != nil {
			return false, err
		}
		if tooBig {
			if err := writeOptionReply(w, opt, repErrTooBig, nil); err != nil {
				return false, err
			}
			continue
		}
		switch opt {
		case optStructuredReply:
			structured = true
			if err := writeOptionReply(w, opt, repAck, nil); err != nil {
				return false, err
			}
		case optGo, optInfo:
			want, _, ok := parseInfoOption(data)
			if !ok {
				if err := writeOptionReply(w, opt, repErrInvalid, nil); err != nil {
					return false, err
				}
				continue
			}
			if want != name {
				if err := writeOptionReply(w, opt, repErrUnknown, nil); err != nil {
					return false, err
				}
				continue
			}
			if err := writeInfoReplies(w, opt, size); err != nil {
				return false, err
			}
			if opt == optGo {
				return structured, nil
			}
		case optExportName:
			if string(data) != name {
				return false, fmt.Errorf("%w: unknown export name", ErrProtocol)
			}
			if err := writeExportNameReply(w, size, noZeroes); err != nil {
				return false, err
			}
			return structured, nil
		case optList:
			if err := writeOptionReply(w, opt, repServer, appendString32(nil, name)); err != nil {
				return false, err
			}
			if err := writeOptionReply(w, opt, repAck, nil); err != nil {
				return false, err
			}
		case optAbort:
			if err := writeOptionReply(w, opt, repAck, nil); err != nil {
				return false, err
			}
			return false, errServerAbort
		default:
			if err := writeOptionReply(w, opt, repErrUnsup, nil); err != nil {
				return false, err
			}
		}
	}
	return false, fmt.Errorf("%w: more than %d options", ErrProtocol, maxServerOptions)
}

// readServerOption reads one option header and its data. An option whose data
// is larger than maxServerOptionData is consumed and reported as tooBig, so
// the caller can answer NBD_REP_ERR_TOO_BIG; one larger than
// maxServerOptionDiscard ends the connection.
func readServerOption(br *bufio.Reader) (opt uint32, data []byte, tooBig bool, err error) {
	var h [16]byte
	if _, err := io.ReadFull(br, h[:]); err != nil {
		return 0, nil, false, fmt.Errorf("read option: %w", err)
	}
	if m := binary.BigEndian.Uint64(h[:]); m != magicIHaveOpt {
		return 0, nil, false, fmt.Errorf("%w: bad option magic %#x", ErrProtocol, m)
	}
	opt = binary.BigEndian.Uint32(h[8:])
	n := binary.BigEndian.Uint32(h[12:])
	if n > maxServerOptionDiscard {
		return 0, nil, false, fmt.Errorf("%w: option %d carries %d bytes, at most %d", ErrProtocol, opt, n, maxServerOptionDiscard)
	}
	if n > maxServerOptionData {
		if _, err := io.CopyN(io.Discard, br, int64(n)); err != nil {
			return 0, nil, false, fmt.Errorf("discard option %d data: %w", opt, err)
		}
		return opt, nil, true, nil
	}
	data = make([]byte, n)
	if _, err := io.ReadFull(br, data); err != nil {
		return 0, nil, false, fmt.Errorf("read option %d data: %w", opt, err)
	}
	return opt, data, false, nil
}

// parseInfoOption parses the payload of NBD_OPT_GO or NBD_OPT_INFO: a 32-bit
// length-prefixed export name followed by a 16-bit count of 16-bit info
// requests. It returns the name and the requested info types.
func parseInfoOption(data []byte) (name string, infos []uint16, ok bool) {
	if len(data) < 4 {
		return "", nil, false
	}
	nameLen := binary.BigEndian.Uint32(data)
	if nameLen > maxStringLen || uint64(nameLen) > uint64(len(data)-4) {
		return "", nil, false
	}
	name = string(data[4 : 4+nameLen])
	if !utf8.ValidString(name) {
		return "", nil, false
	}
	rest := data[4+nameLen:]
	if len(rest) < 2 {
		return "", nil, false
	}
	count := binary.BigEndian.Uint16(rest)
	if len(rest) != 2+2*int(count) {
		return "", nil, false
	}
	infos = make([]uint16, count)
	for i := range count {
		infos[i] = binary.BigEndian.Uint16(rest[2+2*i:])
	}
	return name, infos, true
}

// writeInfoReplies sends NBD_REP_INFO for NBD_INFO_EXPORT and
// NBD_INFO_BLOCK_SIZE followed by NBD_REP_ACK.
func writeInfoReplies(w io.Writer, opt uint32, size uint64) error {
	exportInfo := binary.BigEndian.AppendUint16(nil, infoExport)
	exportInfo = binary.BigEndian.AppendUint64(exportInfo, size)
	exportInfo = binary.BigEndian.AppendUint16(exportInfo, serverTransmissionFlags)
	if err := writeOptionReply(w, opt, repInfo, exportInfo); err != nil {
		return err
	}
	blockInfo := binary.BigEndian.AppendUint16(nil, infoBlockSize)
	blockInfo = binary.BigEndian.AppendUint32(blockInfo, 1)
	blockInfo = binary.BigEndian.AppendUint32(blockInfo, 4096)
	blockInfo = binary.BigEndian.AppendUint32(blockInfo, maxPayloadCap)
	if err := writeOptionReply(w, opt, repInfo, blockInfo); err != nil {
		return err
	}
	return writeOptionReply(w, opt, repAck, nil)
}

// writeExportNameReply answers NBD_OPT_EXPORT_NAME: the size, the transmission
// flags, and, unless the client negotiated NBD_FLAG_C_NO_ZEROES, 124 zero
// bytes.
func writeExportNameReply(w io.Writer, size uint64, noZeroes bool) error {
	b := binary.BigEndian.AppendUint64(nil, size)
	b = binary.BigEndian.AppendUint16(b, serverTransmissionFlags)
	if !noZeroes {
		b = append(b, make([]byte, 124)...)
	}
	if _, err := w.Write(b); err != nil {
		return fmt.Errorf("send export name reply: %w", err)
	}
	return nil
}

// writeOptionReply sends one option reply header and its payload.
func writeOptionReply(w io.Writer, opt, typ uint32, data []byte) error {
	var h [20]byte
	binary.BigEndian.PutUint64(h[0:], magicOptReply)
	binary.BigEndian.PutUint32(h[8:], opt)
	binary.BigEndian.PutUint32(h[12:], typ)
	binary.BigEndian.PutUint32(h[16:], uint32(len(data)))
	if len(data) == 0 {
		_, err := w.Write(h[:])
		return err
	}
	bufs := net.Buffers{h[:], data}
	_, err := bufs.WriteTo(w)
	return err
}

// serveTransmission serves requests until the client disconnects, the
// connection fails or the context ends. It waits for every in-flight request
// before returning.
func serveTransmission(ctx context.Context, cancel context.CancelFunc, br *bufio.Reader, conn net.Conn, size uint64, exp Export, cfg serverConfig, structured bool) {
	var (
		writeMu sync.Mutex
		wg      sync.WaitGroup
		sem     = make(chan struct{}, cfg.maxInFlight)
	)
	// reply sends one complete reply. Data is sent as one simple reply or one
	// structured data chunk; an error as one simple error reply or one
	// structured error chunk. A write failure ends the connection.
	reply := func(cookie, off uint64, errno uint32, data []byte) {
		writeMu.Lock()
		defer writeMu.Unlock()
		var err error
		if structured {
			err = writeStructuredReply(conn, cookie, off, errno, data)
		} else {
			err = writeSimpleReply(conn, cookie, errno, data)
		}
		if err != nil {
			cancel()
		}
	}

	// fail ends the connection after the in-flight requests end.
	fail := func() {
		cancel()
		wg.Wait()
	}

loop:
	for {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break loop
		}
		var h [requestHeaderLength]byte
		if _, err := io.ReadFull(br, h[:]); err != nil {
			<-sem
			break
		}
		if m := binary.BigEndian.Uint32(h[:]); m != magicRequest {
			<-sem
			break
		}
		flags := binary.BigEndian.Uint16(h[4:])
		cmd := binary.BigEndian.Uint16(h[6:])
		cookie := binary.BigEndian.Uint64(h[8:])
		off := binary.BigEndian.Uint64(h[16:])
		length := binary.BigEndian.Uint32(h[24:])

		// WRITE always carries length bytes of payload, so consume it before
		// answering, whatever the flags: a payload left in the stream would be
		// parsed as the next request header. Only a payload too large to be
		// legitimate ends the connection.
		if cmd == cmdWrite {
			if length > maxPayloadCap {
				<-sem
				fail()
				return
			}
			if length > 0 {
				if _, err := io.CopyN(io.Discard, br, int64(length)); err != nil {
					<-sem
					fail()
					return
				}
			}
			<-sem
			if flags != 0 {
				reply(cookie, off, errnoEINVAL, nil)
			} else {
				reply(cookie, off, errnoEPERM, nil)
			}
			continue
		}
		if flags != 0 && !(structured && cmd == cmdRead && flags == cmdFlagDF) {
			<-sem
			reply(cookie, off, errnoEINVAL, nil)
			continue
		}
		switch cmd {
		case cmdDisc:
			<-sem
			wg.Wait()
			return
		case cmdRead:
			if length == 0 || length > maxPayloadCap || off > size || uint64(length) > size-off {
				<-sem
				reply(cookie, off, errnoEINVAL, nil)
				continue
			}
			wg.Go(func() {
				defer func() { <-sem }()
				buf := make([]byte, length)
				if err := exp.ReadAt(ctx, buf, off); err != nil {
					if ctx.Err() != nil {
						return
					}
					cfg.log.Warn("nbd: read failed", "export", cfg.name, "offset", off, "length", length, "error", err)
					reply(cookie, off, errnoEIO, nil)
					return
				}
				reply(cookie, off, 0, buf)
			})
		case cmdWriteZeroes, cmdTrim:
			// The export is read-only; neither command carries a payload.
			<-sem
			reply(cookie, off, errnoEPERM, nil)
		default:
			<-sem
			reply(cookie, off, errnoEINVAL, nil)
		}
	}
	fail()
}

// writeSimpleReply sends a simple reply header and its data.
func writeSimpleReply(w io.Writer, cookie uint64, errno uint32, data []byte) error {
	var h [16]byte
	binary.BigEndian.PutUint32(h[0:], magicSimpleReply)
	binary.BigEndian.PutUint32(h[4:], errno)
	binary.BigEndian.PutUint64(h[8:], cookie)
	if len(data) == 0 {
		_, err := w.Write(h[:])
		return err
	}
	bufs := net.Buffers{h[:], data}
	_, err := bufs.WriteTo(w)
	return err
}

// writeStructuredReply sends one structured reply chunk: NBD_REPLY_TYPE_ERROR
// for an errno, else NBD_REPLY_TYPE_OFFSET_DATA, both with the done flag.
func writeStructuredReply(w io.Writer, cookie, off uint64, errno uint32, data []byte) error {
	var h [28]byte
	binary.BigEndian.PutUint32(h[0:], magicStructured)
	binary.BigEndian.PutUint16(h[4:], replyFlagDone)
	binary.BigEndian.PutUint64(h[8:], cookie)
	if errno != 0 {
		binary.BigEndian.PutUint16(h[6:], replyError)
		binary.BigEndian.PutUint32(h[16:], 6)
		binary.BigEndian.PutUint32(h[20:], errno)
		// Bytes 24:26 are the zero message length.
		bufs := net.Buffers{h[:26]}
		_, err := bufs.WriteTo(w)
		return err
	}
	binary.BigEndian.PutUint16(h[6:], replyOffsetData)
	binary.BigEndian.PutUint32(h[16:], uint32(8+len(data)))
	binary.BigEndian.PutUint64(h[20:], off)
	if len(data) == 0 {
		bufs := net.Buffers{h[:28]}
		_, err := bufs.WriteTo(w)
		return err
	}
	bufs := net.Buffers{h[:28], data}
	_, err := bufs.WriteTo(w)
	return err
}
