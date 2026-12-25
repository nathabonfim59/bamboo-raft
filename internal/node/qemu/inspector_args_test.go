package qemu

import (
	"slices"
	"strings"
	"testing"
)

// TestInspectorArgsGolden pins the whole argv as a literal: two read-only
// disks, a vsock device, no network and no writable node.
func TestInspectorArgsGolden(t *testing.T) {
	got, err := InspectorArgs(InspectorConfig{ID: "inspector_00ff", CPU: "Haswell-noTSX,+vmx,enforce", CID: 7, ReconnectSeconds: 30})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"-name", "guest=inspector_00ff,process=inspector_00ff",
		"-machine", "q35,accel=kvm",
		"-cpu", "Haswell-noTSX,+vmx,enforce",
		"-nodefaults", "-no-user-config", "-no-reboot",
		"-m", "512M",
		"-smp", "1",
		"-kernel", "/proc/self/fd/3",
		"-initrd", "/proc/self/fd/4",
		"-append", "console=ttyS0,115200n8 panic=-1 quiet",
		"-blockdev", "driver=qcow2,node-name=base,read-only=on,file.driver=file,file.node-name=basefile,file.filename=/proc/self/fd/6,file.cache.direct=off,file.cache.no-flush=off",
		"-blockdev", "driver=qcow2,node-name=lazy,read-only=on,backing=base,file.driver=nbd,file.node-name=lazyfile,file.server.type=unix,file.server.path=/control/lazy.sock,file.export=lazy,file.reconnect-delay=30",
		"-device", "virtio-blk-pci,drive=base,serial=bbraft-base",
		"-device", "virtio-blk-pci,drive=lazy,serial=bbraft-snapshot",
		"-device", "vhost-vsock-pci,guest-cid=7,vhostfd=5",
		"-chardev", "socket,id=serial0,path=/control/tty.sock,server=on,wait=off",
		"-serial", "chardev:serial0",
		"-qmp", "unix:/control/qmp.sock,server=on,wait=off",
		"-display", "none",
		"-sandbox", "on,obsolete=deny,elevateprivileges=deny,spawn=deny,resourcecontrol=deny",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("inspector argv\n got %q\nwant %q", got, want)
	}
	for _, value := range lazyBlockdevs(got) {
		if !strings.Contains(value, ",read-only=on,") {
			t.Errorf("an inspector disk is not read-only: %s", value)
		}
	}
	for _, word := range []string{"netdev", "virtio-net", "balloon", "vmgenid", "virtio-rng"} {
		if strings.Contains(strings.Join(got, " "), word) {
			t.Errorf("the inspector argv names %s", word)
		}
	}
}

func TestInspectorArgsRefusals(t *testing.T) {
	good := InspectorConfig{ID: "inspector_00ff", CPU: "Haswell-noTSX,enforce", CID: 7, ReconnectSeconds: 30}
	tests := []struct {
		name string
		edit func(*InspectorConfig)
		want string
	}{
		{"no id", func(c *InspectorConfig) { c.ID = "" }, "inspector id"},
		{"id with an option", func(c *InspectorConfig) { c.ID = "a,process=b" }, "inspector id"},
		{"no cpu", func(c *InspectorConfig) { c.CPU = "" }, "CPU option"},
		{"cpu with a key", func(c *InspectorConfig) { c.CPU = "host,file=/etc/passwd" }, "CPU option"},
		{"host cid", func(c *InspectorConfig) { c.CID = 2 }, "vsock cid"},
		{"any cid", func(c *InspectorConfig) { c.CID = 1<<32 - 1 }, "vsock cid"},
		{"no delay", func(c *InspectorConfig) { c.ReconnectSeconds = 0 }, "reconnect delay"},
		{"delay above an hour", func(c *InspectorConfig) { c.ReconnectSeconds = 3601 }, "reconnect delay"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := good
			tt.edit(&c)
			if argv, err := InspectorArgs(c); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("InspectorArgs = %q, %v; want an error naming %q", argv, err, tt.want)
			}
		})
	}
}
