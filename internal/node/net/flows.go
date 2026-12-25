package nodenet

// Ending the connection-tracking entries of an SSH ingress.
//
// A closed SSH ingress keeps its DNAT and answers every packet of an old flow
// with a TCP reset (nft.go); what lets those reject rules see a flow's guest
// side is the flow's conntrack entry. Before the ingress opens again the
// entries are deleted, so a flow that sent nothing while closed cannot go on
// through the reopened rules: its next packet makes a new entry, which is not
// a SYN and so is reset (the SYN-only rule of nft.go).
//
// The entries are deleted over ctnetlink, the conntrack netlink interface, with
// golang.org/x/sys: a dump of the IPv4 table, then one delete per entry whose
// original tuple is TCP to the ingress address and port. The kernel filters
// nothing for us, which keeps it the same on every kernel the node supports.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"golang.org/x/sys/unix"
)

// Flows deletes connection-tracking entries. The real implementation is
// [netlinkFlows]; tests inject a recorder, and the privileged test one that
// opens its socket in another network namespace.
type Flows interface {
	// DeleteTCPFlows deletes every IPv4 conntrack entry whose original
	// tuple is TCP to dst and returns how many it deleted. An entry that is
	// gone before its delete is not an error.
	DeleteTCPFlows(ctx context.Context, dst netip.AddrPort) (int, error)
}

// ctnetlink numbers that golang.org/x/sys does not define, from the kernel's
// include/uapi/linux/netfilter/nfnetlink_conntrack.h.
const (
	ipctnlMsgCtNew    = 0 // enum cntl_msg_types: IPCTNL_MSG_CT_NEW
	ipctnlMsgCtGet    = 1 // IPCTNL_MSG_CT_GET
	ipctnlMsgCtDelete = 2 // IPCTNL_MSG_CT_DELETE

	ctaTupleOrig = 1  // enum ctattr_type: CTA_TUPLE_ORIG (nested)
	ctaID        = 12 // CTA_ID (be32)
	ctaZone      = 18 // CTA_ZONE (be16)

	ctaTupleIP    = 1 // enum ctattr_tuple: CTA_TUPLE_IP (nested)
	ctaTupleProto = 2 // CTA_TUPLE_PROTO (nested)

	ctaIPv4Dst = 2 // enum ctattr_ip: CTA_IP_V4_DST

	ctaProtoNum     = 1 // enum ctattr_l4proto: CTA_PROTO_NUM (u8)
	ctaProtoDstPort = 3 // CTA_PROTO_DST_PORT (be16)
)

const (
	// nlaTypeMask strips the nesting and byte order flags off an attribute
	// type (NLA_TYPE_MASK).
	nlaTypeMask = ^uint16(unix.NLA_F_NESTED | unix.NLA_F_NET_BYTEORDER)
	// sizeofNfgenmsg is struct nfgenmsg: family, version, res_id.
	sizeofNfgenmsg = 4
	// flowsRounds bounds the dump-and-delete rounds of one DeleteTCPFlows.
	// A closed ingress makes no new entry for the tuple (its packets are
	// reset, their entries never confirmed), so the second dump normally
	// finds none.
	flowsRounds = 3
	// flowsTimeout bounds each send and receive on the netlink socket when
	// the caller's context has no closer deadline.
	flowsTimeout = 5 * time.Second
	// flowsBufSize is the receive buffer: one read holds one datagram of a
	// dump, which the kernel keeps well below this.
	flowsBufSize = 1 << 17
)

// netlinkFlows is the production [Flows].
type netlinkFlows struct {
	// socket opens a bound NETLINK_NETFILTER socket; nil opens one in the
	// caller's network namespace, the node's.
	socket func() (int, error)
}

// ctEntry is one conntrack entry of a dump, as much of it as a delete names.
type ctEntry struct {
	// orig, id and zone are the entry's CTA_TUPLE_ORIG, CTA_ID and CTA_ZONE
	// attributes as the kernel sent them, header included; id and zone are
	// nil when absent.
	orig, id, zone []byte
	// proto and dst are decoded from orig: the L4 protocol and the original
	// destination address and port.
	proto uint8
	dst   netip.AddrPort
}

// clone returns e with its own copies of the attribute bytes.
func (e ctEntry) clone() ctEntry {
	e.orig, e.id, e.zone = bytes.Clone(e.orig), bytes.Clone(e.id), bytes.Clone(e.zone)
	return e
}

// DeleteTCPFlows implements [Flows].
func (f netlinkFlows) DeleteTCPFlows(ctx context.Context, dst netip.AddrPort) (int, error) {
	if !dst.Addr().Is4() || dst.Addr().Is4In6() || dst.Port() == 0 {
		return 0, fmt.Errorf("nodenet: delete flows: %s is not an IPv4 address and port", dst)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	open := f.socket
	if open == nil {
		open = openNetfilterSocket
	}
	fd, err := open()
	if err != nil {
		return 0, fmt.Errorf("nodenet: delete flows to %s: %w", dst, err)
	}
	defer unix.Close(fd)
	c := &nlConn{fd: fd, buf: make([]byte, flowsBufSize)}
	if err := c.setTimeout(ctx); err != nil {
		return 0, fmt.Errorf("nodenet: delete flows to %s: %w", dst, err)
	}
	deleted := 0
	for round := 0; ; round++ {
		matches, err := c.dump(ctx, func(e ctEntry) bool { return e.proto == unix.IPPROTO_TCP && e.dst == dst })
		if err != nil {
			return deleted, fmt.Errorf("nodenet: delete flows to %s: dump: %w", dst, err)
		}
		if len(matches) == 0 {
			return deleted, nil
		}
		if round == flowsRounds {
			return deleted, fmt.Errorf("nodenet: delete flows to %s: %d remain after %d rounds", dst, len(matches), flowsRounds)
		}
		for _, e := range matches {
			if err := ctx.Err(); err != nil {
				return deleted, err
			}
			gone, err := c.delete(ctx, e)
			if err != nil {
				return deleted, fmt.Errorf("nodenet: delete flows to %s: %w", dst, err)
			}
			if gone {
				deleted++
			}
		}
	}
}

// openNetfilterSocket opens and binds a NETLINK_NETFILTER socket in the
// calling thread's network namespace.
func openNetfilterSocket() (int, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_NETFILTER)
	if err != nil {
		return -1, fmt.Errorf("open a netfilter netlink socket: %w", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		unix.Close(fd)
		return -1, fmt.Errorf("bind a netfilter netlink socket: %w", err)
	}
	return fd, nil
}

// nlConn is one netlink socket and its request sequence.
type nlConn struct {
	fd  int
	seq uint32
	buf []byte
}

// setTimeout bounds every send and receive by the caller's deadline or
// flowsTimeout, whichever is sooner.
func (c *nlConn) setTimeout(ctx context.Context) error {
	limit := flowsTimeout
	if deadline, ok := ctx.Deadline(); ok {
		limit = max(min(limit, time.Until(deadline)), time.Millisecond)
	}
	tv := unix.NsecToTimeval(limit.Nanoseconds())
	if err := unix.SetsockoptTimeval(c.fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &tv); err != nil {
		return fmt.Errorf("set the receive timeout: %w", err)
	}
	if err := unix.SetsockoptTimeval(c.fd, unix.SOL_SOCKET, unix.SO_SNDTIMEO, &tv); err != nil {
		return fmt.Errorf("set the send timeout: %w", err)
	}
	return nil
}

func (c *nlConn) send(msg []byte) error {
	for {
		err := unix.Sendto(c.fd, msg, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK})
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// receive reads one datagram and splits it into messages.
func (c *nlConn) receive(ctx context.Context) ([]nlMessage, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, _, err := unix.Recvfrom(c.fd, c.buf, unix.MSG_TRUNC)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EAGAIN):
			return nil, errors.New("no answer from the kernel in time")
		case err != nil:
			return nil, err
		case n > len(c.buf):
			return nil, fmt.Errorf("a netlink message of %d bytes is larger than the %d byte buffer", n, len(c.buf))
		}
		return splitNetlink(c.buf[:n])
	}
}

// dump lists the entries of the IPv4 conntrack table that keep accepts. The
// entries it returns own their bytes: the receive buffer is read again for
// the next datagram.
func (c *nlConn) dump(ctx context.Context, keep func(ctEntry) bool) ([]ctEntry, error) {
	c.seq++
	seq := c.seq
	if err := c.send(ctDumpRequest(seq)); err != nil {
		return nil, err
	}
	var out []ctEntry
	for {
		msgs, err := c.receive(ctx)
		if err != nil {
			return nil, err
		}
		for _, m := range msgs {
			if m.seq != seq {
				continue
			}
			switch m.typ {
			case unix.NLMSG_DONE:
				if errno := doneErrno(m.payload); errno != 0 {
					return nil, errno
				}
				return out, nil
			case unix.NLMSG_ERROR:
				errno, err := ackErrno(m.payload)
				if err != nil {
					return nil, err
				}
				if errno != 0 {
					return nil, errno
				}
			case ctMsgType(ipctnlMsgCtNew):
				e, err := parseCtEntry(m.payload)
				if err != nil {
					return nil, err
				}
				if keep(e) {
					out = append(out, e.clone())
				}
			}
		}
	}
}

// delete deletes one entry. gone is false when the entry no longer existed.
func (c *nlConn) delete(ctx context.Context, e ctEntry) (gone bool, err error) {
	c.seq++
	seq := c.seq
	if err := c.send(ctDeleteRequest(seq, e)); err != nil {
		return false, err
	}
	for {
		msgs, err := c.receive(ctx)
		if err != nil {
			return false, err
		}
		for _, m := range msgs {
			if m.seq != seq || m.typ != unix.NLMSG_ERROR {
				continue
			}
			errno, err := ackErrno(m.payload)
			switch {
			case err != nil:
				return false, err
			case errno == 0:
				return true, nil
			case errno == unix.ENOENT:
				return false, nil
			default:
				return false, fmt.Errorf("delete an entry to %s: %w", e.dst, errno)
			}
		}
	}
}

// nlMessage is one netlink message: its header's type and sequence, and the
// payload after the header.
type nlMessage struct {
	typ     uint16
	seq     uint32
	payload []byte
}

// splitNetlink splits a datagram into its messages.
func splitNetlink(b []byte) ([]nlMessage, error) {
	var out []nlMessage
	for len(b) > 0 {
		if len(b) < unix.NLMSG_HDRLEN {
			return nil, fmt.Errorf("a netlink message of %d bytes has no whole header", len(b))
		}
		length := binary.NativeEndian.Uint32(b[0:4])
		if length < unix.NLMSG_HDRLEN || uint64(length) > uint64(len(b)) {
			return nil, fmt.Errorf("a netlink message says %d bytes, %d are left", length, len(b))
		}
		out = append(out, nlMessage{
			typ:     binary.NativeEndian.Uint16(b[4:6]),
			seq:     binary.NativeEndian.Uint32(b[8:12]),
			payload: b[unix.NLMSG_HDRLEN:length],
		})
		b = b[min(nlAlign(int(length)), len(b)):]
	}
	return out, nil
}

// ackErrno reads the error of an NLMSG_ERROR payload (struct nlmsgerr): 0 is
// an acknowledgement.
func ackErrno(payload []byte) (unix.Errno, error) {
	if len(payload) < 4 {
		return 0, errors.New("a netlink error message without its error")
	}
	return unix.Errno(-int32(binary.NativeEndian.Uint32(payload[0:4]))), nil
}

// doneErrno reads the error an NLMSG_DONE of a dump may carry; 0 when it has
// none.
func doneErrno(payload []byte) unix.Errno {
	if len(payload) < 4 {
		return 0
	}
	return unix.Errno(-int32(binary.NativeEndian.Uint32(payload[0:4])))
}

// ctMsgType is the netlink message type of a ctnetlink message.
func ctMsgType(msg uint16) uint16 { return unix.NFNL_SUBSYS_CTNETLINK<<8 | msg }

// ctDumpRequest is the request for a dump of the IPv4 conntrack table.
func ctDumpRequest(seq uint32) []byte {
	return nlRequest(ctMsgType(ipctnlMsgCtGet), unix.NLM_F_REQUEST|unix.NLM_F_DUMP, seq, nil)
}

// ctDeleteRequest is the request that deletes e, acknowledged: the entry is
// named by its original tuple, its id and its zone as the dump gave them.
func ctDeleteRequest(seq uint32, e ctEntry) []byte {
	var attrs []byte
	for _, a := range [][]byte{e.orig, e.id, e.zone} {
		if a == nil {
			continue
		}
		attrs = append(attrs, a...)
		attrs = append(attrs, make([]byte, nlAlign(len(a))-len(a))...)
	}
	return nlRequest(ctMsgType(ipctnlMsgCtDelete), unix.NLM_F_REQUEST|unix.NLM_F_ACK, seq, attrs)
}

// nlRequest builds a netfilter netlink message for the IPv4 family.
func nlRequest(typ, flags uint16, seq uint32, attrs []byte) []byte {
	length := unix.NLMSG_HDRLEN + sizeofNfgenmsg + len(attrs)
	b := make([]byte, 0, length)
	b = binary.NativeEndian.AppendUint32(b, uint32(length))
	b = binary.NativeEndian.AppendUint16(b, typ)
	b = binary.NativeEndian.AppendUint16(b, flags)
	b = binary.NativeEndian.AppendUint32(b, seq)
	b = binary.NativeEndian.AppendUint32(b, 0) // the kernel's port id
	b = append(b, unix.AF_INET, unix.NFNETLINK_V0)
	b = binary.BigEndian.AppendUint16(b, 0) // res_id
	return append(b, attrs...)
}

// parseCtEntry reads one entry of a dump: the nfgenmsg, then its attributes.
func parseCtEntry(payload []byte) (ctEntry, error) {
	if len(payload) < sizeofNfgenmsg {
		return ctEntry{}, errors.New("a conntrack entry without its nfgenmsg")
	}
	var e ctEntry
	err := netlinkAttrs(payload[sizeofNfgenmsg:], func(typ uint16, value, whole []byte) error {
		switch typ {
		case ctaTupleOrig:
			e.orig = whole
			return parseCtTuple(value, &e)
		case ctaID:
			e.id = whole
		case ctaZone:
			e.zone = whole
		}
		return nil
	})
	if err != nil {
		return ctEntry{}, fmt.Errorf("a conntrack entry: %w", err)
	}
	if e.orig == nil {
		return ctEntry{}, errors.New("a conntrack entry without its original tuple")
	}
	return e, nil
}

// parseCtTuple decodes the protocol and destination of an original tuple. An
// IPv6 or portless tuple leaves dst invalid, which matches no IPv4 port.
func parseCtTuple(b []byte, e *ctEntry) error {
	var addr netip.Addr
	var port uint16
	err := netlinkAttrs(b, func(typ uint16, value, _ []byte) error {
		switch typ {
		case ctaTupleIP:
			return netlinkAttrs(value, func(typ uint16, value, _ []byte) error {
				if typ == ctaIPv4Dst {
					if len(value) != 4 {
						return fmt.Errorf("an IPv4 destination of %d bytes", len(value))
					}
					addr = netip.AddrFrom4([4]byte(value))
				}
				return nil
			})
		case ctaTupleProto:
			return netlinkAttrs(value, func(typ uint16, value, _ []byte) error {
				switch typ {
				case ctaProtoNum:
					if len(value) != 1 {
						return fmt.Errorf("a protocol number of %d bytes", len(value))
					}
					e.proto = value[0]
				case ctaProtoDstPort:
					if len(value) != 2 {
						return fmt.Errorf("a destination port of %d bytes", len(value))
					}
					port = binary.BigEndian.Uint16(value)
				}
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return err
	}
	if addr.IsValid() && port != 0 {
		e.dst = netip.AddrPortFrom(addr, port)
	}
	return nil
}

// netlinkAttrs calls fn for each attribute of b with its type (flags
// stripped), its value and the whole attribute, header included.
func netlinkAttrs(b []byte, fn func(typ uint16, value, whole []byte) error) error {
	for len(b) > 0 {
		if len(b) < unix.SizeofNlAttr {
			return fmt.Errorf("%d bytes left after the last attribute", len(b))
		}
		length := int(binary.NativeEndian.Uint16(b[0:2]))
		if length < unix.SizeofNlAttr || length > len(b) {
			return fmt.Errorf("an attribute says %d bytes, %d are left", length, len(b))
		}
		if err := fn(binary.NativeEndian.Uint16(b[2:4])&nlaTypeMask, b[unix.SizeofNlAttr:length], b[:length]); err != nil {
			return err
		}
		b = b[min(nlAlign(length), len(b)):]
	}
	return nil
}

// nlAlign rounds n up to the 4-byte netlink alignment.
func nlAlign(n int) int { return (n + 3) &^ 3 }
