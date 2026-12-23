#!/usr/bin/env python3
"""Tests the swap role on throwaway Debian 13 VMs: conversion with pages in
swap, refusals, reboots, crashes between any two steps, disks in another order
or missing, and the way back.

Run it on a disposable machine with /dev/kvm, QEMU, Go and internet access,
from infra/ansible:

    mise exec -- python3 roles/swap/tests/vm.py            # all scenarios
    mise exec -- python3 roles/swap/tests/vm.py main crash # some

It needs about 10 GiB of disk and, with --jobs 4, 8 GiB of RAM.
"""

import argparse
import concurrent.futures
import functools
import hashlib
import http.server
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
ANSIBLE = os.path.abspath(os.path.join(HERE, "../../.."))
REPO = os.path.abspath(os.path.join(ANSIBLE, "../.."))
IMAGES = "https://cloud.debian.org/images/cloud/trixie/latest"
IMAGE = "debian-13-generic-amd64.qcow2"
# The guest computes the planted text, so that it is in no command line or log.
PLANTED = b"PLANTED-" + hashlib.sha256(b"swap role test").hexdigest().encode()
SWAPS = 2
OPTIONS = argparse.Namespace()

GUEST_LIB = r'''
import hashlib, os, subprocess, sys
PLANTED = b"PLANTED-" + hashlib.sha256(b"swap role test").hexdigest().encode()
def sh(c): subprocess.run(c, shell=True, check=True)
def plant(path, size):
    block = (PLANTED + b" ") * (1048576 // (len(PLANTED) + 1))
    block += b"x" * (1048576 - len(block))
    with open(path, "r+b" if path.startswith("/dev/") else "wb") as f:
        for _ in range(size >> 20): f.write(block)
        f.flush(); os.fsync(f.fileno())
'''

SETUP = GUEST_LIB + r'''
sh("apt-get -qq update")
sh("systemctl disable --now apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service 2>/dev/null || true")
fstab = open("/etc/fstab").read()
for i, disk in enumerate(("one", "two")):
    dev = "/dev/disk/by-id/virtio-" + disk
    sh(f"printf ',512M,L\n,512M,S\n' | sfdisk -q --label gpt {dev} && udevadm settle")
    sh(f"mkfs.ext4 -q -L data{i+1} {dev}-part1")
    plant(dev + "-part2", 512 << 20)
    uuid = f"{i+1}{i+1}{i+1}{i+1}{i+1}{i+1}{i+1}{i+1}-2222-4333-8444-555555555555"
    sh(f"mkswap -q -U {uuid} {dev}-part2")
    fstab += f"UUID={uuid} none swap sw 0 0\n"
open("/etc/fstab", "w").write(fstab + "LABEL=data1 /data ext4 defaults 0 2\n")
sh("mkdir -p /data && systemctl daemon-reload && mount /data && swapon -a && sync")
'''

SWAP_FILE = GUEST_LIB + r'''
os.umask(0o077)
plant("/swapfile", 128 << 20)
sh("mkswap -q /swapfile && echo /swapfile none swap defaults,pri=10 0 0 >> /etc/fstab && swapon -a && sync")
'''

# Fills memory with the planted text, and says on SIGUSR1 whether it is intact.
HOLDER = GUEST_LIB + r'''
import signal, time
MIB = int(sys.argv[1])
block = (PLANTED + b" ") * (1048576 // (len(PLANTED) + 1))
block += b"x" * (1048576 - len(block))
held = [bytearray(block) for _ in range(MIB)]
def check(*_):
    ok = all(h == block for h in held)
    with open("/run/holder", "w") as f: f.write("intact" if ok else "BROKEN")
signal.signal(signal.SIGUSR1, check)
check()
while True: time.sleep(60)
'''

# More memory than the VM has RAM, written and read twice.
PRESSURE = r'''
import hashlib, sys
n = int(sys.argv[1])
def page(i, r): return hashlib.sha256(b"%d %d" % (i, r)).digest() * 32768
for r in range(2):
    held = [page(i, r) for i in range(n)]
    assert all(held[i] == page(i, r) for i in range(n)), "memory changed"
    del held
print("ok")
'''

# Runs the module and resets the machine right after the given step of the
# given entry, without writing anything back first.
CRASH = r'''
import json, sys
sys.path.insert(0, "/root")
import bbraft_swap as bs
state, want, nth = sys.argv[1], sys.argv[2], int(sys.argv[3])
seen = 0
def step(name):
    global seen
    if name == "off": seen += 1
    if name == want and seen == nth:
        open("/proc/sysrq-trigger", "w").write("b")
bs.step = step
bs.apply({"state": state, "priority": 10, "reserve_mib": 0, "with_running_vms": False,
          "fstab": "/etc/fstab", "crypttab": "/etc/crypttab"}, False)
print("no crash")
'''

STATE = r'''
import json, os, sys
sys.path.insert(0, "/root")
import bbraft_swap as bs
swaps = bs.parse_swaps(bs.read("/proc/swaps"))
print(json.dumps({
    "active": {p: {"priority": v[1], "used_mib": v[0] // 1024,
                   "crypt": p.startswith("/dev/") and bs.is_crypt(bs.majmin_of(p))} for p, v in swaps.items()},
    "fstab": [s for _, s, _ in bs.fstab_swaps(bs.read("/etc/fstab"))],
    "crypttab": sorted(bs.crypttab_devices(bs.read_or_empty("/etc/crypttab"))),
    "copies": [f for f in os.listdir("/etc") if f.endswith(bs.COPY_SUFFIX)],
}))
'''

FINGERPRINT = r'''
set -eu
cat /etc/fstab /etc/crypttab 2>/dev/null | sha256sum
ls /etc | sha256sum
for d in /dev/disk/by-id/virtio-one-part2 /dev/disk/by-id/virtio-two-part2; do
	dd if=$d bs=1M count=1 iflag=direct status=none | sha256sum
done
awk 'NR > 1 {print $1, $5}' /proc/swaps
'''


class Failed(Exception):
    pass


def says(out, message):
    """Whether Ansible's output has the message; it wraps long lines."""
    return message in re.sub(r"\s+", " ", out)


def check(ok, what, detail=""):
    if not ok:
        raise Failed("%s%s" % (what, "\n" + str(detail) if detail != "" else ""))


def sh(*argv, **kw):
    p = subprocess.run(argv, capture_output=True, text=True, stdin=subprocess.DEVNULL, **kw)
    check(p.returncode == 0, "%s: exit %d" % (argv[0], p.returncode), p.stdout + p.stderr)
    return p.stdout


class VM:
    ports = iter(range(22100, 23000))
    lock = threading.Lock()

    def __init__(self, name, base):
        """A VM on its own copy of the three disks of base."""
        self.name, self.dir = name, os.path.join(OPTIONS.dir, name)
        os.makedirs(self.dir)
        self.p = None
        with VM.lock:
            self.port = next(VM.ports)
        sh("qemu-img", "create", "-q", "-f", "qcow2", "-F", "qcow2", "-b", os.path.join(base, "root"), self.path("root"))
        for d in ("one", "two"):
            sh("cp", "--sparse=always", os.path.join(base, d), self.path(d))

    def path(self, name):
        return os.path.join(self.dir, name)

    def log(self, *what):
        print("%7.1fs [%s]" % (time.monotonic() - OPTIONS.start, self.name), *what, flush=True)

    def start(self, disks=("root", "one", "two")):
        """Starts the VM and returns the seconds until it took a login."""
        args = ["qemu-system-x86_64", "-enable-kvm", "-machine", "q35", "-cpu", "host", "-smp", "2", "-m", "2048", "-display", "none",
                "-serial", "file:" + self.path("console"), "-nodefaults",
                "-vga", "std",  # without a VGA card the Debian image resets right after GRUB
                "-netdev", "user,id=n,hostfwd=tcp:127.0.0.1:%d-:22" % self.port, "-device", "virtio-net-pci,netdev=n",
                "-smbios", "type=1,serial=ds=nocloud;s=http://10.0.2.2:%d/" % OPTIONS.seed]
        for d in disks:
            args += ["-drive", "if=none,id=%s,file=%s,format=%s,discard=unmap,cache=writeback" % (
                d, self.path(d), "qcow2" if d == "root" else "raw"),
                "-device", "virtio-blk-pci,drive=%s,serial=%s%s" % (d, d, ",bootindex=1" if d == "root" else "")]
        with open(self.path("qemu.log"), "ab") as log:
            self.p = subprocess.Popen(args, stdout=log, stderr=log)
        return self.wait()

    def ssh_args(self):
        return ["-i", OPTIONS.key, "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
                "-o", "LogLevel=ERROR", "-o", "ConnectTimeout=3", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=24"]

    def run(self, command, stdin="", ok=True, timeout=600):
        p = subprocess.run(["ssh", *self.ssh_args(), "-p", str(self.port), "debian@127.0.0.1", "sudo " + command],
                           input=stdin, capture_output=True, text=True, timeout=timeout)
        if ok:
            check(p.returncode == 0, "%s: exit %d" % (command, p.returncode), p.stdout + p.stderr)
        return p

    def python(self, script, *args, **kw):
        return self.run("python3 - " + " ".join(args), stdin=script, **kw)

    def boot_id(self):
        p = self.run("cat /proc/sys/kernel/random/boot_id", ok=False, timeout=20)
        return p.stdout.strip() if p.returncode == 0 else None

    def wait(self, old=None, limit=240):
        t = time.monotonic()
        while time.monotonic() - t < limit:
            check(self.p.poll() is None, "QEMU ended", self.p.returncode)
            try:
                if self.boot_id() not in (None, old):
                    return time.monotonic() - t
            except subprocess.TimeoutExpired:
                pass
            time.sleep(0.3)
        with open(self.path("console"), errors="replace") as f:
            raise Failed("the VM did not come up in %d s\n%s" % (limit, f.read()[-4000:]))

    def reboot(self):
        old = self.boot_id()
        self.run("systemctl reboot", ok=False)
        return self.wait(old)

    def stop(self):
        if self.p and self.p.poll() is None:
            self.run("systemctl poweroff", ok=False)
            try:
                self.p.wait(90)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()

    def kill(self):
        if self.p and self.p.poll() is None:
            self.p.kill()
            self.p.wait()

    def put(self, name, text):
        self.run("sh -c 'cat > /root/%s'" % name, stdin=text)

    def state(self):
        return json.loads(self.python(STATE).stdout)

    def role(self, *extra, ok=True):
        """Runs the role; returns (output, changed tasks)."""
        inventory = self.path("inventory.yml")
        with open(inventory, "w", encoding="utf-8") as f:
            json.dump({"all": {"hosts": {"vm": {
                "ansible_host": "127.0.0.1", "ansible_port": self.port, "ansible_user": "debian",
                "ansible_ssh_private_key_file": OPTIONS.key, "ansible_python_interpreter": "/usr/bin/python3",
                "ansible_ssh_common_args": "-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null"}}}}, f)
        args = ["ansible-playbook", "-i", inventory, os.path.join(HERE, "role.yml")]
        for e in extra:
            args += ["-e", e] if "=" in e else [e]
        p = subprocess.run(args, capture_output=True, text=True, stdin=subprocess.DEVNULL, cwd=ANSIBLE)
        out = p.stdout + p.stderr
        check((p.returncode == 0) == ok, "role %s: exit %d" % (" ".join(extra), p.returncode), out)
        return out, int(re.search(r"changed=(\d+)", out).group(1))

    def expect(self, encrypted, what, count=SWAPS):
        """Checks that count swaps are active, all encrypted or all plain."""
        s = self.state()
        check(len(s["active"]) == count, "%s: want %d active swaps" % (what, count), s)
        for path, a in s["active"].items():
            check(a["crypt"] == encrypted, "%s: %s is %sencrypted" % (what, path, "" if a["crypt"] else "not "), s)
            check(a["priority"] == 10, "%s: priority of %s" % (what, path), s)
        check(len(s["fstab"]) == SWAPS and len(s["crypttab"]) == (SWAPS if encrypted else 0), "%s: fstab, crypttab" % what, s)
        return s

    def node_sees(self, want):
        """What bbraft-node would warn about."""
        out = self.run("env BBRAFT_TEST_HOST_SWAP=%s /root/hostswap.test -test.run TestSystemSwap -test.v" % want, ok=False)
        check(out.returncode == 0 and "--- PASS: TestSystemSwap" in out.stdout, "bbraft-node's view", out.stdout)

    def count_planted(self, *disks):
        """How often the planted text can be read from the disks, as raw bytes."""
        self.run("sync")
        n = {}
        for d in disks:
            path = self.path(d)
            if d == "root":
                path = self.path("root.raw")
                sh("qemu-img", "convert", "-U", "-O", "raw", self.path("root"), path)
            p = subprocess.run(["grep", "-aoc", PLANTED.decode(), path], capture_output=True, text=True)
            n[d] = int(p.stdout)
            if d == "root":
                os.unlink(path)
        return n

    def hold(self, mib):
        """Starts a process with the planted text in memory and swaps it out."""
        self.put("holder.py", HOLDER)
        self.run("systemd-run -q --unit=holder python3 /root/holder.py %d" % mib)
        self.run("sh -c 'for i in $(seq 100); do [ -e /run/holder ] && exit; sleep 0.2; done; exit 1'")
        self.swap_out(mib)

    def swap_out(self, mib):
        self.run("sh -c 'echo %dM > /sys/fs/cgroup/system.slice/holder.service/memory.reclaim || true'" % mib)
        used = sum(a["used_mib"] for a in self.state()["active"].values())
        check(used >= mib // 2, "only %d MiB went to swap" % used)
        return used

    def holder_intact(self):
        self.run("sh -c 'rm /run/holder; systemctl kill -s USR1 holder; "
                 "for i in $(seq 100); do [ -s /run/holder ] && break; sleep 0.2; done; grep -q intact /run/holder'")


def base_disks():
    """Installs the two bases: "plain", and "ready" with the packages the role
    needs, for the scenarios that don't test their installation."""
    image = os.path.join(OPTIONS.dir, IMAGE)
    sh("curl", "-fsSL", "--retry", "3", "-o", image, "%s/%s" % (IMAGES, IMAGE))
    sums = sh("curl", "-fsSL", "--retry", "3", IMAGES + "/SHA512SUMS")
    want = next(l.split()[0] for l in sums.splitlines() if l.split()[1] == IMAGE)
    with open(image, "rb") as f:
        check(hashlib.file_digest(f, "sha512").hexdigest() == want, "checksum of the image")
    empty = os.path.join(OPTIONS.dir, "empty")
    os.makedirs(empty)
    sh("qemu-img", "create", "-q", "-f", "qcow2", "-F", "qcow2", "-b", image, os.path.join(empty, "root"), "8G")
    for d in ("one", "two"):
        sh("truncate", "-s", "1040M", os.path.join(empty, d))
    vm = VM("plain", empty)
    vm.start()
    vm.run("cloud-init status --wait", ok=False)
    vm.python(SETUP)
    with open(os.path.join(HERE, "../library/bbraft_swap.py"), encoding="utf-8") as f:
        vm.put("bbraft_swap.py", f.read())
    vm.put("crash.py", CRASH)
    sh("scp", *vm.ssh_args(), "-P", str(vm.port), os.path.join(OPTIONS.dir, "hostswap.test"), "debian@127.0.0.1:")
    vm.run("mv /home/debian/hostswap.test /root/")
    vm.stop()
    ready = VM("ready", vm.dir)
    ready.start()
    ready.run("env DEBIAN_FRONTEND=noninteractive apt-get -qq install -y --no-install-recommends systemd-cryptsetup")
    ready.stop()


def base(name):
    return os.path.join(OPTIONS.dir, name)


# --- Scenarios ------------------------------------------------------------------


def scenario_main(vm):
    """Conversion of a host in use, then boots with the disks changed."""
    vm.log("plain boot: login after %.1f s" % vm.start())
    vm.role("swap_encrypt=false")  # sets only the priorities
    vm.expect(False, "before")
    vm.node_sees("/dev/vdb2,/dev/vdc2")
    vm.hold(300)
    before = vm.count_planted("one", "two")
    check(all(before.values()), "the planted text must be readable before", before)

    # A VM runs: nothing changes, and the role says so.
    vm.run("cp /bin/sleep /root/qemu-system-x86_64")
    vm.run("systemd-run -q --unit=fakevm /root/qemu-system-x86_64 infinity")
    was = vm.run("sh", stdin=FINGERPRINT).stdout
    out, changed = vm.role()
    check(changed == 0 and says(out, "NOT ENCRYPTED") and says(out, "swap_convert_with_running_vms=true"), "with a VM", out)
    check(vm.run("sh", stdin=FINGERPRINT).stdout == was, "with a VM: something changed")
    # New priorities alone don't turn swap off under a VM either.
    out, _ = vm.role("swap_encrypt=false", "swap_priority=11")
    check(says(out, "new swap priorities apply at the next boot") and
          all(a["priority"] == 10 for a in vm.state()["active"].values()), "a new priority with a VM", out)
    vm.role("swap_encrypt=false")
    check(vm.run("sh", stdin=FINGERPRINT).stdout == was, "the priority is not back")
    out, _ = vm.role("swap_encrypt=false", "swap_priority=11", "swap_convert_with_running_vms=true")
    check(says(out, "swap is on with its new priorities") and
          all(a["priority"] == 11 for a in vm.state()["active"].values()), "a new priority", out)
    vm.role("swap_encrypt=false", "swap_convert_with_running_vms=true")
    vm.expect(False, "the old priority")
    check(vm.run("sh", stdin=FINGERPRINT).stdout == was, "the priority is not back")
    vm.swap_out(300)
    was = vm.run("sh", stdin=FINGERPRINT).stdout  # it covers pages in the first MiB of the swap
    out, _ = vm.role("--check", "swap_convert_with_running_vms=true")
    check(vm.run("sh", stdin=FINGERPRINT).stdout == was, "--check changed something", out)

    t = time.monotonic()
    out, _ = vm.role("swap_convert_with_running_vms=true")
    vm.log("converted %d swaps in %.0f s" % (SWAPS, time.monotonic() - t))
    check(says(out, "fstab.before-bbraft-swap"), "the copies are not named", out)
    s = vm.expect(True, "converted")
    check(len(s["copies"]) == 2, "copies", s)
    vm.holder_intact()
    vm.node_sees("none")
    check(vm.role()[1] == 0, "the second run changed something")
    used = vm.swap_out(300)
    after = vm.count_planted("one", "two")
    check(not any(after.values()), "the planted text is still readable", after)
    vm.log("planted text on the disks: before %s, after %s with %d MiB in encrypted swap" % (before, after, used))

    key = "sh -c 'dmsetup table --showkeys --target crypt | sort | sha256sum'"
    old = vm.run(key).stdout
    vm.log("boot with encrypted swap: login after %.1f s" % vm.reboot())
    s = vm.expect(True, "after a reboot")
    check(vm.run(key).stdout != old, "the keys are the same after a reboot")
    out, changed = vm.role()
    check(changed == 1 and not vm.state()["copies"], "the first run after the boot removes the copies", out)
    check(vm.role()[1] == 0, "the run after that changed something")
    check("RESUME=none" in vm.run("cat /etc/initramfs-tools/conf.d/resume").stdout, "RESUME")

    vm.stop()

    vm.log("disks in another order: login after %.1f s" % vm.start(("two", "root", "one")))
    vm.expect(True, "disks in another order")
    check(vm.run("findmnt -no SOURCE /data").stdout.strip() == "/dev/vdc1", "the order did not change")
    vm.stop()

    seconds = vm.start(("root", "one"))
    vm.log("second disk missing: login after %.1f s" % seconds)
    check(seconds < 45, "the boot waited for the missing disk")
    vm.run("systemctl is-active multi-user.target")
    vm.expect(True, "second disk missing", SWAPS - 1)
    t = time.monotonic()
    out, changed = vm.role()
    check(changed == 0 and says(out, "is not active, the host runs without it"), "role without the disk", out)
    check(time.monotonic() - t < 60, "the role waited for the missing disk")
    vm.stop()

    # The partition gets another use: nothing may format it.
    vm.start()
    vm.expect(True, "the disk is back")
    name = "bbraft_swap_22222222"
    vm.run("systemctl stop dev-mapper-%s.swap" % name)
    vm.run("systemctl stop systemd-cryptsetup@%s" % name)
    vm.run("mkfs.ext4 -qF -L mine /dev/disk/by-id/virtio-two-part2")
    vm.run("sh -c 'mount LABEL=mine /mnt && echo precious > /mnt/file && umount /mnt'")
    seconds = vm.reboot()
    vm.log("partition reused for data: login after %.1f s" % seconds)
    check(seconds < 45, "the boot waited for the marker")
    vm.expect(True, "partition reused", SWAPS - 1)
    out, changed = vm.role()
    check(changed == 0 and says(out, "is not active"), "role with a reused partition", out)
    check(vm.run("sh -c 'mount LABEL=mine /mnt && cat /mnt/file && umount /mnt'").stdout == "precious\n", "the data is gone")
    vm.stop()


def scenario_refuse(vm):
    """Each refusal leaves the host as it was."""
    vm.start()
    vm.role("swap_encrypt=false")
    vm.hold(300)

    def refused(what, message, *extra):
        was = vm.run("sh", stdin=FINGERPRINT).stdout
        out, _ = vm.role(*extra, ok=False)
        check(says(out, message), "%s: want the message %r" % (what, message), out)
        check(vm.run("sh", stdin=FINGERPRINT).stdout == was, "%s: something changed" % what)
        vm.log("refused:", what)

    refused("too little memory", "not enough free memory to turn swap off", "swap_reserve_mib=4096")
    group = "/sys/fs/cgroup/system.slice/holder.service"
    vm.run("sh -c 'echo $(($(cat %s/memory.current) + 20971520)) > %s/memory.max'" % (group, group))
    refused("a cgroup that would pass its limit", "would kill processes of the cgroup system.slice/holder.service")
    vm.run("sh -c 'echo max > %s/memory.max'" % group)
    vm.run("sh -c 'umask 077; dd if=/dev/zero of=/extra bs=1M count=70 status=none; mkswap -q /extra; swapon /extra'")
    refused("active swap that is not in fstab", "/extra is active swap but not in fstab")
    vm.run("swapoff /extra")
    vm.python(SWAP_FILE)
    check(vm.count_planted("root")["root"] > 0, "the planted text must be readable in the swap file")
    refused("a swap file", "swap file /swapfile: a swap file cannot be encrypted safely")
    vm.node_sees("/dev/vdb2,/dev/vdc2,/swapfile")
    check(vm.role("swap_encrypt=false")[1] == 0, "swap_encrypt=false with a swap file changed something")
    # As infra/README.md tells the operator.
    vm.run("sh -c 'swapoff /swapfile && shred -n 0 -z -u /swapfile && sed -i /swapfile/d /etc/fstab'")
    n = vm.count_planted("root")
    check(n["root"] == 0, "the removed swap file is still readable", n)

    two = "/dev/disk/by-id/virtio-two-part2"
    vm.run("swapoff " + two)
    vm.run("sh -c 'mkfs.ext4 -qF -U 22222222-2222-4333-8444-555555555555 %s && udevadm settle'" % two)
    refused("another file system with the UUID in fstab", "has no swap signature")
    vm.run("mount %s /mnt" % two)
    refused("a mounted device", "is mounted at /mnt")
    vm.run("umount /mnt")
    vm.run("sh -c 'mkswap -qf -U 33333333-2222-4333-8444-555555555555 %s && udevadm settle'" % two)
    refused("a device that is not the one in fstab", "names 0 devices")
    vm.run("sed -i s/^UUID=22222222-/UUID=33333333-/ /etc/fstab")
    vm.role()
    vm.expect(True, "after the refusals")
    vm.holder_intact()
    vm.stop()


def scenario_back(vm):
    """Encrypted, plain and encrypted again, with pages in swap."""
    vm.start()
    vm.hold(300)
    for encrypt in (True, False, True, False):
        vm.role("swap_encrypt=%s" % str(encrypt).lower())
        s = vm.expect(encrypt, "swap_encrypt=%s" % encrypt)
        check(vm.role("swap_encrypt=%s" % str(encrypt).lower())[1] == 0, "the second run changed something")
        vm.node_sees("none" if encrypt else ",".join(sorted(s["active"])))
        vm.holder_intact()
        vm.swap_out(300)
    vm.log("plain again: login after %.1f s" % vm.reboot())
    vm.expect(False, "plain after a reboot")
    vm.run("sh -c '! systemctl list-units --all --plain --no-legend \"systemd-cryptsetup@*\" | grep .'")
    vm.stop()


CRASHES = [("encrypted", s, 1) for s in ("off", "erase", "marker", "crypttab", "fstab", "on")] + \
          [("encrypted", s, 2) for s in ("marker", "crypttab", "fstab")] + \
          [("plain", s, n) for n in (1, 2) for s in ("off", "fstab", "crypttab", "mkswap", "on")]


def scenario_crash(vm, state, step, entry):
    """The machine resets right after a step: it boots, and a run finishes."""
    vm.start()
    encrypted = state == "encrypted"
    if not encrypted:
        vm.role()
        vm.expect(True, "before the way back")
    old = vm.boot_id()
    vm.run("systemd-run -q --unit=crash python3 /root/crash.py %s %s %d" % (state, step, entry))
    vm.run("sh -c 'while systemctl -q is-active crash; do sleep 0.2; done; journalctl -u crash >&2; exit 1'", ok=False, timeout=120)
    vm.wait(old)
    seconds = float(vm.run("cat /proc/uptime").stdout.split()[0])
    s = vm.state()
    check(len(s["active"]) >= SWAPS - 1, "too little swap after the crash", s)
    vm.role("swap_encrypt=%s" % str(encrypted).lower())
    vm.expect(encrypted, "after the crash and a new run")
    out, changed = vm.role("swap_encrypt=%s" % str(encrypted).lower())
    check(changed == 0, "the second run changed something", out)
    vm.log("crash after %s: login at most %.1f s after the kernel started, with %d of %d swaps; a new run finished it"
           % (step, seconds, len(s["active"]), SWAPS))


def scenario_pressure(vm, encrypt, mib=2400):
    """A process needs more memory than the VM has: it must get it from swap,
    slowly, and the VM must stay reachable."""
    vm.start()
    vm.role("swap_encrypt=%s" % str(encrypt).lower())
    vm.run("sh -c 'echo 30 > /proc/sys/kernel/hung_task_timeout_secs; dmesg -n 7'")
    vm.put("pressure.py", PRESSURE)
    vm.run("systemd-run -q --unit=pressure python3 /root/pressure.py %d" % mib)
    t, slowest = time.monotonic(), 0
    while True:
        asked = time.monotonic()
        try:
            state = vm.run("systemctl is-active pressure", ok=False, timeout=60).stdout.strip()
        except subprocess.TimeoutExpired:
            state = ""
        slowest = max(slowest, time.monotonic() - asked)
        if state not in ("", "active"):
            break
        if time.monotonic() - t > 300:
            with open(vm.path("console"), errors="replace") as f:
                raise Failed("still not done after 300 s, slowest answer %.0f s\n%s" % (slowest, f.read()[-6000:]))
        time.sleep(1)
    log = vm.run("journalctl -o cat -u pressure").stdout
    check("ok" in log.split(), "memory pressure", log + vm.run("sh -c 'dmesg | tail -30'").stdout)
    vm.log("%d MiB in a VM with 2048 MiB, twice: %.0f s, slowest answer %.1f s; swap %s" % (
        mib, time.monotonic() - t, slowest, {k: v["used_mib"] for k, v in vm.state()["active"].items()}))


# --- Main -------------------------------------------------------------------------


class Seed(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


def scenarios(names):
    out = [("main", base("plain"), scenario_main), ("refuse", base("plain"), scenario_refuse),
           ("back", base("plain"), scenario_back)]
    out += [("pressure-" + n, base("ready"), functools.partial(scenario_pressure, encrypt=e))
            for n, e in (("plain", False), ("encrypted", True))]
    out += [("crash-%s-%s-%d" % c, base("ready"), functools.partial(scenario_crash, state=c[0], step=c[1], entry=c[2]))
            for c in CRASHES]
    return [s for s in out if not names or any(s[0].startswith(n) for n in names)]


def run_one(name, disks, f):
    vm = None
    try:
        vm = VM(name, disks)
        f(vm)
        return None
    except Exception as e:  # one scenario must not end the others
        return "%s: %s" % (name, e if isinstance(e, Failed) else traceback.format_exc())
    finally:
        if vm:
            vm.kill()
            shutil.rmtree(vm.dir, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("names", nargs="*", help="only scenarios that start with one of these")
    ap.add_argument("--jobs", type=int, default=4, help="VMs at a time")
    ap.parse_args(namespace=OPTIONS)
    for tool in ("qemu-system-x86_64", "qemu-img", "curl", "ssh", "scp", "ssh-keygen", "go", "ansible-playbook"):
        if not shutil.which(tool):
            sys.exit("%s not found" % tool)
    if not os.access("/dev/kvm", os.W_OK):
        sys.exit("/dev/kvm is not writable")
    os.environ.update(ANSIBLE_CONFIG=os.path.join(ANSIBLE, "ansible.cfg"), PYTHONDONTWRITEBYTECODE="1")
    OPTIONS.start = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="bbraft-swap-vm-") as OPTIONS.dir:
        OPTIONS.key = os.path.join(OPTIONS.dir, "key")
        sh("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", OPTIONS.key)
        seed = os.path.join(OPTIONS.dir, "seed")
        os.makedirs(seed)
        with open(OPTIONS.key + ".pub", encoding="ascii") as f:
            user = {"ssh_authorized_keys": [f.read().strip()], "package_update": False}
        for name, text in (("user-data", "#cloud-config\n" + json.dumps(user)), ("meta-data", "instance-id: swap\n"),
                           ("vendor-data", ""), ("network-config", "")):
            with open(os.path.join(seed, name), "w", encoding="ascii") as f:
                f.write(text)
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Seed, directory=seed))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        OPTIONS.seed = server.server_address[1]
        sh("go", "test", "-c", "-o", os.path.join(OPTIONS.dir, "hostswap.test"), "./internal/node/hostswap", cwd=REPO,
           env=dict(os.environ, CGO_ENABLED="0"))
        try:
            base_disks()
        except Failed as e:
            sys.exit("FAIL: preparing the disks: %s" % e)
        todo = scenarios(OPTIONS.names)
        print("%7.1fs disks ready, %d scenarios" % (time.monotonic() - OPTIONS.start, len(todo)), flush=True)
        failures = []
        with concurrent.futures.ThreadPoolExecutor(OPTIONS.jobs) as pool:
            for failure in pool.map(lambda s: run_one(*s), todo):
                if failure:
                    failures.append(failure)
        for failure in failures:
            print("FAIL: " + failure, flush=True)
        print("%d of %d scenarios passed in %.0f s" % (
            len(todo) - len(failures), len(todo), time.monotonic() - OPTIONS.start))
        sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
