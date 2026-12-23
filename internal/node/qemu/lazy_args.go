package qemu

import (
	"errors"
	"fmt"
	"strconv"
)

// Lazy restore adds one read-only qcow2 node, "lazy", between "base" and the
// root disk. Its data comes from the node's own NBD export over a unix socket,
// so blocks of a restored VM that are not local yet are fetched on first read.
//
//	base (qcow2, ro) <- lazy (qcow2, ro, file=nbd) <- rootdisk (qcow2, rw)
//
// Config.Lazy nil keeps the graph without that node, byte for byte.

const (
	// lazyNode and lazyFileNode are the QMP node names of the lazy layer and
	// of its NBD protocol node; the jailer's grammar accepts exactly these.
	lazyNode     = "lazy"
	lazyFileNode = "lazyfile"
	// lazyExport is the NBD export name the node serves the lazy image as.
	lazyExport = "lazy"
	baseNode   = "base"

	minLazyReconnectSeconds = 1
	maxLazyReconnectSeconds = 3600
)

// LazyBacking describes the lazy layer's NBD connection.
type LazyBacking struct {
	// SocketPath is the host path of the node's NBD unix socket
	// (vms/<id>/lazy.sock). Only the non-jailed forms use it: the jailed and
	// jailed maintenance forms always connect to JailLazyPath inside
	// the chroot, so SocketPath may be empty there. When used it must be
	// absolute, clean and free of the characters QEMU's option syntax forbids.
	SocketPath string
	// ReconnectSeconds is the NBD client's reconnect-delay: how long QEMU
	// keeps retrying a lost connection before failing requests. It must be
	// 1..3600; there is no default.
	ReconnectSeconds uint32
}

// validate checks the delay and, when the socket path is used (jailed false),
// the path as well.
func (l *LazyBacking) validate(jailed bool) error {
	if l.ReconnectSeconds < minLazyReconnectSeconds || l.ReconnectSeconds > maxLazyReconnectSeconds {
		return fmt.Errorf("qemu: lazy reconnect delay %d out of range %d..%d seconds",
			l.ReconnectSeconds, minLazyReconnectSeconds, maxLazyReconnectSeconds)
	}
	if jailed {
		return nil
	}
	return checkOptionPath("lazy socket", l.SocketPath)
}

// validateLazy checks Config.Lazy for the form about to be rendered. jailed
// forms read the base through an inherited descriptor and the socket through
// the chroot path; the others need BasePath and the host socket path.
func (c Config) validateLazy(jailed bool) error {
	if c.Lazy == nil {
		return nil
	}
	if err := c.Lazy.validate(jailed); err != nil {
		return err
	}
	if !jailed {
		if c.BasePath == "" {
			return errors.New("qemu: lazy restore without the jail needs Config.BasePath, the image's root.qcow2")
		}
		return checkOptionPath("base", c.BasePath)
	}
	return nil
}

// lazyBlockdev renders the lazy layer's -blockdev value over the NBD socket
// at path. Its backing is the base node; the root disk names it as backing.
func lazyBlockdev(path string, reconnectSeconds uint32) string {
	return "driver=qcow2,node-name=" + lazyNode + ",read-only=on,backing=" + baseNode +
		",file.driver=nbd,file.node-name=" + lazyFileNode +
		",file.server.type=unix,file.server.path=" + path +
		",file.export=" + lazyExport +
		",file.reconnect-delay=" + strconv.FormatUint(uint64(reconnectSeconds), 10)
}

// overlayBacking is the node the root disk names as backing: the lazy layer
// when Config.Lazy is set, otherwise the base.
func (c Config) overlayBacking() string {
	if c.Lazy != nil {
		return lazyNode
	}
	return baseNode
}

// jailedBlockdevs renders the jailed graph's -blockdev values (base, optional
// lazy, overlay) for the given inherited descriptors. The base and overlay
// strings are exactly the forms the jailer validates.
func (c Config) jailedBlockdevs(baseFD, overlayFD int) []string {
	out := []string{"driver=qcow2,node-name=" + baseNode + ",read-only=on,file.driver=file,file.node-name=basefile," +
		"file.filename=" + fdArg(baseFD) + ",file.cache.direct=off,file.cache.no-flush=off"}
	if c.Lazy != nil {
		out = append(out, lazyBlockdev(JailLazyPath, c.Lazy.ReconnectSeconds))
	}
	return append(out, "driver=qcow2,node-name="+rootDiskNode+",lazy-refcounts=off,backing="+c.overlayBacking()+
		",file.driver=file,file.node-name=rootfile,file.filename="+fdArg(overlayFD)+
		",file.cache.direct=off,file.cache.no-flush=off")
}

// plainBlockdevs renders the non-jailed -blockdev values. Without Lazy that
// is the single root disk, which opens its stored backing file (the 2a graph).
// With Lazy the graph is explicit: base, lazy, root disk.
func (c Config) plainBlockdevs() []string {
	if c.Lazy == nil {
		return []string{"driver=qcow2,node-name=" + rootDiskNode + ",lazy-refcounts=off," +
			"file.driver=file,file.node-name=rootfile,file.filename=" + c.DiskPath +
			",file.cache.direct=off,file.cache.no-flush=off"}
	}
	return []string{
		"driver=qcow2,node-name=" + baseNode + ",read-only=on,file.driver=file,file.node-name=basefile," +
			"file.filename=" + c.BasePath + ",file.cache.direct=off,file.cache.no-flush=off",
		lazyBlockdev(c.Lazy.SocketPath, c.Lazy.ReconnectSeconds),
		"driver=qcow2,node-name=" + rootDiskNode + ",lazy-refcounts=off,backing=" + lazyNode +
			",file.driver=file,file.node-name=rootfile,file.filename=" + c.DiskPath +
			",file.cache.direct=off,file.cache.no-flush=off",
	}
}

// blockdevArgs flattens values into repeated "-blockdev" options.
func blockdevArgs(values []string) []string {
	out := make([]string, 0, 2*len(values))
	for _, v := range values {
		out = append(out, "-blockdev", v)
	}
	return out
}
