// Package lazy restores a sandbox's disk from a snapshot manifest without
// downloading it first.
//
// A lazily restored VM boots on the block chain
//
//	base  ←  lazy  ←  rootdisk
//
// where base is the image's root.qcow2, rootdisk is the VM's local qcow2
// overlay (it takes every guest write), and lazy is a read-only qcow2 image
// that does not exist on disk: the node computes it from the manifest
// ([NewImage]) and serves it over NBD. QEMU opens it as
// driver=qcow2,read-only=on,backing=base,file.driver=nbd,... .
//
// The lazy image's clusters say exactly what the manifest says (decision D1):
// a data entry is an allocated cluster whose bytes the node fetches from the
// object store on first read, a zero entry is a qcow2 zero cluster (reads as
// zeroes, never the base), and a chunk the manifest does not list is
// unallocated, so QEMU reads the base. A later block-stream with
// base-node=base copies only the manifest's chunks into rootdisk and drops
// lazy, leaving the overlay as thin over the base as an eager restore.
//
// The image layout (decision D2) is a qcow2 version 3 image with 2 MiB
// clusters and 16-bit refcounts whose data region is identity-mapped: guest
// offset g lives at host offset [Image.DataStart] + g, so a host read maps to
// a chunk index with one division. Its metadata is consistent (qemu-img check
// reports no errors or leaks) and costs a few KiB of memory per image: L2
// tables and refcount blocks are generated on read from the sorted manifest.
package lazy
