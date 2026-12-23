"""Unit tests of library/bbraft_swap.py. They touch only temporary files; the
real conversion is tested in a VM (vm.sh)."""

import os
import shutil
import stat
import struct
import sys
import tempfile
import unittest
import uuid
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "library"))
import bbraft_swap as bs  # noqa: E402

A = "11111111-2222-4333-8444-555555555555"
B = "aaaaaaaa-2222-4333-8444-555555555555"
MEMINFO = "MemTotal:       16777216 kB\nMemFree:         1000000 kB\nMemAvailable:    %d kB\n"
FSTAB = """# /etc/fstab
UUID=99999999-2222-4333-8444-555555555555 / ext4 errors=remount-ro 0 1
#UUID=%s none swap sw 0 0
UUID=%s none swap sw,pri=10 0 0
UUID=%s\tnone\tswap\tdefaults\t0\t0
""" % (A, A, B)


def swap_head(identity):
    head = bytearray(bs.PAGE)
    struct.pack_into("<III", head, 1024, 1, 1000, 0)
    head[1036:1052] = uuid.UUID(identity).bytes
    head[bs.PAGE - 10:] = b"SWAPSPACE2"
    return bytes(head)


class Text(unittest.TestCase):
    def test_fstab_swaps(self):
        got = bs.fstab_swaps(FSTAB + "/swap\\040file none swap sw 0 0\n")
        self.assertEqual(got, [(3, "UUID=" + A, "sw,pri=10"), (4, "UUID=" + B, "defaults"), (5, "/swap file", "sw")])

    def test_edit_fstab_changes_one_line(self):
        got = bs.edit_fstab(FSTAB, "UUID=" + A, "/dev/mapper/bbraft_swap_11111111", 10).splitlines()
        want = FSTAB.splitlines()
        want[3] = "/dev/mapper/bbraft_swap_11111111 none swap sw,%s,nofail,pri=10 0 0" % bs.TIMEOUT
        self.assertEqual(got, want)

    def test_edit_fstab_there_and_back(self):
        there = bs.edit_fstab(FSTAB, "UUID=" + A, "/dev/mapper/x", 10)
        back = bs.edit_fstab(there, "/dev/mapper/x", "UUID=" + A, 10)
        self.assertEqual(back.splitlines()[3], "UUID=%s none swap sw,%s,nofail,pri=10 0 0" % (A, bs.TIMEOUT))
        self.assertEqual(bs.edit_fstab(back, "UUID=" + A, "/dev/mapper/x", 10), there)

    def test_edit_fstab_refuses_none_or_two(self):
        with self.assertRaisesRegex(bs.SwapError, "0 swap entries"):
            bs.edit_fstab(FSTAB, "/dev/sdz1", "x", 10)
        with self.assertRaisesRegex(bs.SwapError, "2 swap entries"):
            bs.edit_fstab(FSTAB + "UUID=%s none swap sw 0 0\n" % A, "UUID=" + A, "x", 10)

    def test_options(self):
        wait = "x-systemd.device-timeout="
        for old, want in (("defaults", wait + "10s,nofail,pri=10"), ("sw,nofail,pri=3", "sw," + wait + "10s,nofail,pri=10"),
                          ("sw," + wait + "10s,nofail,pri=3", "sw," + wait + "10s,nofail,pri=10"),
                          ("discard,pri=-2," + wait + "60s", "discard," + wait + "60s,nofail,pri=10")):
            self.assertEqual(bs.new_options(old, 10), want)

    def test_crypttab(self):
        old = "# comment\nroot UUID=x none luks\nbbraft_swap_1 /dev/old /dev/urandom swap"
        new = bs.edit_crypttab(old, "bbraft_swap_1", A)
        self.assertEqual(new, "# comment\nroot UUID=x none luks\nbbraft_swap_1 UUID=%s /dev/urandom %s\n" % (A, bs.CRYPT_OPTIONS))
        self.assertEqual(bs.edit_crypttab(new, "bbraft_swap_1", A), new)
        self.assertEqual(bs.crypttab_devices(new), {"root": "UUID=x", "bbraft_swap_1": "UUID=" + A})
        self.assertEqual(bs.drop_crypttab(new, "bbraft_swap_1"), "# comment\nroot UUID=x none luks\n")
        self.assertEqual(bs.edit_crypttab("", "a", "b"), "a UUID=b /dev/urandom %s\n" % bs.CRYPT_OPTIONS)

    def test_the_marker_stays_outside_the_encrypted_part(self):
        self.assertIn("offset=%d," % (bs.MARKER_BYTES // 512), bs.CRYPT_OPTIONS)
        self.assertIn("nofail", bs.CRYPT_OPTIONS.split(","))

    def test_parse_swaps(self):
        got = bs.parse_swaps("Filename Type Size Used Priority\n/dev/sda2 partition 100 40 10\n/swap\\040x file 5 0 -2\n")
        self.assertEqual(got, {"/dev/sda2": (40, 10), "/swap x": (0, -2)})


class Memory(unittest.TestCase):
    GIB = 1 << 20  # in KiB

    def test_reserve(self):
        self.assertEqual(bs.reserve_kib(4 * self.GIB, 0), self.GIB)
        self.assertEqual(bs.reserve_kib(100 * self.GIB, 0), 10 * self.GIB)
        self.assertEqual(bs.reserve_kib(100 * self.GIB, 512), 512 * 1024)

    def test_boundary(self):
        need = 3 * self.GIB + bs.reserve_kib(16 * self.GIB, 0)
        bs.check_memory(3 * self.GIB, MEMINFO % need, 0)
        with self.assertRaisesRegex(bs.SwapError, "not enough free memory.*3072 MiB are swapped out"):
            bs.check_memory(3 * self.GIB, MEMINFO % (need - 1), 0)

    def cgroup(self, root, name, swapped, limit, current, cache):
        d = os.path.join(root, name)
        os.makedirs(d)
        for f, text in (("memory.swap.current", swapped), ("memory.max", limit), ("memory.current", current),
                        ("memory.stat", "anon 1\ninactive_file %d\nactive_file 0" % cache)):
            with open(os.path.join(d, f), "w", encoding="ascii") as w:
                w.write("%s\n" % text)

    def test_cgroups(self):
        for swapped, limit, current, cache, ok in (
                (0, 100, 100, 0, True), (50, "max", 900, 0, True), (50, 100, 50, 0, True),
                (51, 100, 50, 0, False), (51, 100, 60, 10, False), (50, 100, 60, 10, True)):
            with self.subTest(swapped=swapped, limit=limit, current=current), tempfile.TemporaryDirectory() as root:
                self.cgroup(root, "vms/one", swapped, limit, current, cache)
                if ok:
                    bs.check_cgroups(root)
                else:
                    with self.assertRaisesRegex(bs.SwapError, "cgroup vms/one"):
                        bs.check_cgroups(root)


@unittest.skipUnless(shutil.which("mkfs.ext2"), "needs mkfs.ext2")
class Marker(unittest.TestCase):
    def test_image(self):
        image = bs.marker_image(A)
        self.assertEqual(len(image), bs.MARKER_BYTES)
        self.assertEqual(bs.marker_uuid(image), A)
        self.assertIsNone(bs.swap_uuid(image))

    def test_signatures_exclude_each_other(self):
        self.assertEqual(bs.swap_uuid(swap_head(A)), A)
        self.assertIsNone(bs.marker_uuid(swap_head(A)))
        for head in (bytes(bs.PAGE), b""):
            self.assertIsNone(bs.swap_uuid(head))
            self.assertIsNone(bs.marker_uuid(head))

    def test_another_ext_file_system_is_no_marker(self):
        image = bytearray(bs.marker_image(A))
        other = bytearray(image)
        other[1024 + 120:1024 + 136] = b"my-data".ljust(16, b"\0")
        self.assertIsNone(bs.marker_uuid(other))
        bigger = bytearray(image)
        bigger[1024 + 4:1024 + 8] = (1 << 20).to_bytes(4, "little")
        self.assertIsNone(bs.marker_uuid(bigger))


class Resolve(unittest.TestCase):
    DEVICES = [{"path": "/dev/sda2", "uuid": A, "partuuid": "p-2"}, {"path": "/dev/sdb2", "uuid": B}]

    def test_tags(self):
        self.assertEqual(bs.resolve("UUID=" + A, self.DEVICES), "/dev/sda2")
        self.assertEqual(bs.resolve("PARTUUID=p-2", self.DEVICES), "/dev/sda2")
        with self.assertRaisesRegex(bs.SwapError, "names 0 devices"):
            bs.resolve("UUID=x", self.DEVICES)
        with self.assertRaisesRegex(bs.SwapError, "names 2 devices"):
            bs.resolve("UUID=" + A, self.DEVICES + [{"path": "/dev/sdc2", "uuid": A}])

    def test_paths(self):
        with self.assertRaisesRegex(bs.SwapError, "does not exist"):
            bs.resolve("/nonexistent/swapfile", [])
        with self.assertRaisesRegex(bs.SwapError, "unknown kind of name"):
            bs.resolve("swapfile", [])


class Device(unittest.TestCase):
    """A swap partition, played by a file."""

    @classmethod
    def setUpClass(cls):
        cls.image = bs.marker_image(A) if shutil.which("mkfs.ext2") else None

    def setUp(self):
        self.dir = os.path.realpath(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        self.path = os.path.join(self.dir, "sda2")
        with open(self.path, "wb") as f:
            f.write(swap_head(A) + b"planted secret" * 1000)
            f.truncate(bs.MIN_BYTES)

        def as_device(stat_result):
            return lambda path, **kw: mock.Mock(st_mode=stat.S_IFBLK | 0o660, st_rdev=2050) \
                if path == self.path or isinstance(path, int) else stat_result(path, **kw)

        self.kinds, self.crypt = "swap\n", False
        self.device = {"path": self.path, "maj:min": "8:2", "uuid": A, "children": [], "mountpoints": ["[SWAP]", None]}
        for target, value in ((bs.os, {"lstat": as_device(os.lstat), "fstat": as_device(os.fstat)}), (bs, {
                "run": lambda *argv: self.kinds, "is_crypt": lambda *a: self.crypt, "majmin_of": lambda path: "8:2"})):
            for name, f in value.items():
                p = mock.patch.object(target, name, f)
                p.start()
                self.addCleanup(p.stop)

    def inspect(self, source=None):
        return bs.inspect(source or "UUID=" + A, "sw", [self.device], {self.path: (7, 10)})

    def test_plain(self):
        e = self.inspect()
        self.assertEqual((e.state, e.identity, e.size, e.active), ("plain", A, bs.MIN_BYTES, (7, 10)))

    def test_left_alone(self):
        self.crypt = True
        self.assertEqual(self.inspect().state, "encrypted")

    def refuses(self, why):
        with open(self.path, "rb") as f:
            before = f.read()
        with self.assertRaisesRegex(bs.SwapError, why):
            self.inspect()
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def test_refuses_mounted(self):
        self.device["mountpoints"] = ["/mnt"]
        self.refuses("is mounted at /mnt")

    def test_refuses_holders(self):
        self.device["children"] = ["/dev/mapper/vg-data"]
        self.refuses("holds other devices .*vg-data")

    def test_our_own_device_on_it_is_no_holder(self):
        self.device["children"] = ["/dev/mapper/bbraft_swap_11111111"]
        self.assertEqual(self.inspect().state, "plain")

    def test_refuses_another_uuid(self):
        self.device["uuid"] = B
        with self.assertRaisesRegex(bs.SwapError, "not the one in fstab"):
            self.inspect("UUID=" + B)

    def test_refuses_second_signature(self):
        self.kinds = "swap\next4\n"
        self.refuses("more than swap")

    def test_refuses_no_signature(self):
        with open(self.path, "r+b") as f:
            f.write(bytes(bs.PAGE))
        self.refuses("no swap signature")

    def test_refuses_small(self):
        os.truncate(self.path, bs.MIN_BYTES - 1)
        self.refuses("want at least 64")

    def test_refuses_noauto(self):
        with self.assertRaisesRegex(bs.SwapError, "noauto"):
            bs.inspect(self.path, "sw,noauto", [self.device], {})

    def test_changed_after_the_check(self):
        e = self.inspect()
        with open(self.path, "r+b") as f:
            f.write(swap_head(B))
        with self.assertRaisesRegex(bs.SwapError, "changed since"):
            bs.open_exclusive(e)

    @unittest.skipUnless(shutil.which("mkfs.ext2"), "needs mkfs.ext2")
    def test_erase_and_marker(self):
        e = self.inspect()
        with open(self.path, "r+b") as f:
            f.seek(bs.MIN_BYTES - 6)
            f.write(b"secret")
        fd = bs.open_exclusive(e)
        try:
            bs.erase(fd, e)
            bs.write_marker(fd, self.image)
        finally:
            os.close(fd)
        with open(self.path, "rb") as f:
            data = f.read()
        self.assertEqual(len(data), bs.MIN_BYTES)
        self.assertNotIn(b"secret", data)
        self.assertEqual(data[bs.MARKER_BYTES:].count(0), bs.MIN_BYTES - bs.MARKER_BYTES)
        self.kinds = "ext2\n"
        self.assertEqual(self.inspect().state, "marked")


class Reactivate(unittest.TestCase):
    def reactivate(self, vms=0, with_vms=False, room=True):
        def check_room(active, reserve):
            self.assertEqual((list(active), reserve), ([(40, 10), (0, 5)], 7))
            if not room:
                raise bs.SwapError("no room")

        calls = []
        with mock.patch.object(bs, "running_vms", lambda: vms), mock.patch.object(bs, "check_room", check_room), \
                mock.patch.object(bs, "parse_swaps", lambda text: {"/dev/sda2": (40, 10), "/dev/sdb2": (0, 5)}), \
                mock.patch.object(bs, "run", lambda *argv: calls.append(argv)):
            r = bs.reactivate({"with_running_vms": with_vms, "reserve_mib": 7})
        self.assertEqual(calls, [("swapoff", "--all"), ("swapon", "--all")] if r["changed"] else [])
        return r["changed"], r["msg"]

    def test_free_host(self):
        self.assertTrue(self.reactivate()[0])
        self.assertTrue(self.reactivate(vms=2, with_vms=True)[0])

    def test_waits_for_the_boot(self):
        changed, msg = self.reactivate(vms=2)
        self.assertFalse(changed)
        self.assertIn("2 VMs run", msg)
        changed, msg = self.reactivate(room=False)
        self.assertFalse(changed)
        self.assertIn("next boot: no room", msg)


class SwapFile(unittest.TestCase):
    def survey(self, state, crypt):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(os.path.realpath(d), "swapfile")
            for name, text in ((path, "x"), (d + "/fstab", path + " none swap sw 0 0\n")):
                with open(name, "w", encoding="ascii") as f:
                    f.write(text)
            p = {"state": state, "fstab": d + "/fstab", "crypttab": d + "/crypttab", "reserve_mib": 0, "with_running_vms": True}
            with mock.patch.object(bs, "block_devices", lambda: []), mock.patch.object(bs, "is_crypt", lambda *a: crypt), \
                    mock.patch.object(bs, "parse_swaps", lambda text: {path: (0, 10)}):
                entries, todo, _ = bs.survey(p)
                self.assertEqual(todo, [])
                return entries[0].state

    def test_refused(self):
        with self.assertRaisesRegex(bs.SwapError, "cannot be encrypted safely"):
            self.survey("encrypted", False)

    def test_left_alone(self):
        self.assertEqual(self.survey("plain", False), "file")
        self.assertEqual(self.survey("encrypted", True), "encrypted")


class Host(unittest.TestCase):
    def test_is_crypt(self):
        with tempfile.TemporaryDirectory() as root:
            def write(name, text):
                path = os.path.join(root, "dev/block", name)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "w", encoding="ascii") as f:
                    f.write(text)

            write("254:0/dm/uuid", "CRYPT-PLAIN-x\n")
            write("254:1/dm/uuid", "LVM-x\n")
            write("254:1/slaves/dm-0/dev", "254:0\n")
            write("254:2/slaves/dm-0/dev", "254:0\n")
            write("254:2/slaves/sda2/dev", "8:2\n")
            write("8:2/dev", "8:2\n")
            self.assertEqual([bs.is_crypt(d, root) for d in ("254:0", "254:1", "254:2", "8:2", "9:9")],
                             [True, True, False, False, False])

    def test_running_vms(self):
        with tempfile.TemporaryDirectory() as proc:
            for pid, exe, fds in (("1", "/usr/lib/systemd/systemd", []), ("20", "/usr/bin/qemu-system-x86_64", []),
                                  ("30", "/x", ["anon_inode:[eventfd]", "anon_inode:kvm-vm"]), ("40", "/usr/bin/qemu-img", [])):
                os.makedirs(os.path.join(proc, pid, "fd"))
                os.symlink(exe, os.path.join(proc, pid, "exe"))
                for i, target in enumerate(fds):
                    os.symlink(target, os.path.join(proc, pid, "fd", str(i)))
            self.assertEqual(bs.running_vms(proc), 2)

    def test_replace_file_keeps_mode(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "fstab")
            with open(path, "w", encoding="ascii") as f:
                f.write("old")
            os.chmod(path, 0o640)
            bs.replace_file(path, "new\n")
            self.assertEqual((bs.read(path), os.stat(path).st_mode & 0o777, os.listdir(d)), ("new\n", 0o640, ["fstab"]))


class Apply(unittest.TestCase):
    """What is left alone, with the checks and changes replaced."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir)
        self.p = {"state": "encrypted", "priority": 10, "reserve_mib": 0, "with_running_vms": False,
                  "fstab": os.path.join(self.dir, "fstab"), "crypttab": os.path.join(self.dir, "crypttab")}
        with open(self.p["fstab"], "w", encoding="ascii") as f:
            f.write(FSTAB)
        self.entries, self.calls, self.vms, self.fail = [], [], 0, None
        for source, state, active in (("UUID=" + A, "plain", (0, 10)), ("UUID=" + B, "plain", (0, 10))):
            e = bs.Entry(source, "sw")
            e.state, e.path, e.active, e.identity = state, source, active, source[5:]
            self.entries.append(e)

        def change(kind):
            def f(e, *rest):
                if e.source == self.fail:
                    raise bs.SwapError("broken")
                self.calls.append((kind, e.source))
            return f

        for name, f in (("survey", lambda p: (self.entries, bs.to_do(self.entries, p), self.vms)),
                        ("convert", change("convert")), ("revert", change("revert")), ("block_devices", lambda: []),
                        ("check_marker", lambda e, p, devices: None),
                        ("activate", lambda name, priority: self.calls.append(("activate", name)))):
            m = mock.patch.object(bs, name, f)
            m.start()
            self.addCleanup(m.stop)

    def files(self):
        return sorted(os.listdir(self.dir))

    def test_check_only(self):
        r = bs.apply(self.p, True)
        self.assertEqual((r["changed"], r["todo"], self.calls, self.files()), (True, ["UUID=" + A, "UUID=" + B], [], ["fstab"]))

    def test_running_vms_leave_everything(self):
        self.vms = 3
        r = bs.apply(self.p, False)
        self.assertEqual((r["changed"], r["skipped_for_vms"], self.calls, self.files()), (False, 3, [], ["fstab"]))

    def test_converts_and_keeps_copies(self):
        r = bs.apply(self.p, False)
        self.assertEqual(self.calls, [("convert", "UUID=" + A), ("convert", "UUID=" + B)])
        self.assertEqual((r["changed"], r["copies"]), (True, bs.copies(self.p)))
        self.assertEqual(bs.read(bs.copies(self.p)[0]), FSTAB)

    def test_failure_names_what_is_done(self):
        self.fail = "UUID=" + B
        with self.assertRaisesRegex(bs.SwapError, "broken.*Done before it: UUID=%s.*kept as" % A):
            bs.apply(self.p, False)

    def test_first_copies_are_kept(self):
        bs.apply(self.p, False)
        bs.replace_file(self.p["fstab"], "half converted\n")
        bs.apply(self.p, False)
        self.assertEqual(bs.read(bs.copies(self.p)[0]), FSTAB)

    def converted(self, active):
        for e in self.entries:
            e.state, e.path, e.active = "converted", "/dev/mapper/bbraft_swap_" + e.identity[:8], active

    def test_nothing_to_do(self):
        self.converted((0, 10))
        r = bs.apply(self.p, False)
        self.assertEqual((r["changed"], self.calls, r["copies"]), (False, [], []))

    def test_starts_an_idle_one(self):
        self.converted(None)
        self.assertTrue(bs.apply(self.p, False)["changed"])
        self.assertEqual([c[0] for c in self.calls], ["activate", "activate"])

    def test_copies_go_after_a_boot(self):
        bs.apply(self.p, False)
        self.converted((0, 10))
        self.assertEqual(len(bs.apply(self.p, False)["copies"]), 2)
        for c in bs.copies(self.p):
            os.utime(c, (1, 1))
        self.entries[0].active = None
        self.assertFalse(bs.drop_copies(self.p, self.entries), "removed while a swap is not active")
        self.entries[0].active = (0, 10)
        r = bs.apply(self.p, False)
        self.assertEqual((r["changed"], r["copies"]), (True, []))
        self.assertFalse(bs.apply(self.p, False)["changed"])

    def test_copies_stay_when_a_later_run_finishes(self):
        """An interrupted run, a boot, and the run that finishes: the host has
        not started with the new swap yet."""
        bs.apply(self.p, False)
        for c in bs.copies(self.p):
            os.utime(c, (1, 1))
        bs.apply(self.p, False)  # finishes; the files are still "plain" here
        self.converted((0, 10))
        self.assertEqual(len(bs.apply(self.p, False)["copies"]), 2)
        self.assertEqual(bs.read(bs.copies(self.p)[0]), FSTAB)

    def test_back(self):
        self.p["state"] = "plain"
        self.assertEqual(bs.apply(self.p, False)["todo"], [])
        self.converted((0, 10))
        bs.apply(self.p, False)
        self.assertEqual(self.calls, [("revert", "UUID=" + A), ("revert", "UUID=" + B)])


if __name__ == "__main__":
    unittest.main()
