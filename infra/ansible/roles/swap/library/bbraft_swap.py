#!/usr/bin/python
"""Ansible module: turns the host's plain swap into swap encrypted with a
random key at each boot, and back.

Every swap entry of fstab is checked before anything changes. Then each entry
is converted alone, in an order that leaves a host that boots after a crash at
any point:

    off      swapoff
    erase    everything after the first MiB is overwritten, then discarded
    marker   the first MiB becomes a tiny ext2 file system with the UUID the
             swap had; the old swap signature is gone
    crypttab the line that makes a dm-crypt device with a random key
    fstab    the entry names that device
    on       it is started, and checked to be encrypted

The way back: off (and the dm-crypt device goes), fstab, crypttab, mkswap (it
replaces the marker), on.

crypttab's "swap" option formats what its line names at every boot, without a
look at it. The line names the marker, so a partition that got another use
later has no marker and is left alone.

Swap files are refused: dm-crypt reaches a file only through a loop device,
whose writes need memory themselves, and a host that runs out of memory hangs
on that (seen with Linux 6.12).
"""

import glob
import json
import os
import re
import stat
import subprocess
import tempfile
import uuid

MIB = 1 << 20
MARKER_BYTES = MIB  # stays plain: the marker file system
MARKER_LABEL = "bbraft-swap"
PREFIX = "bbraft_swap_"
COPY_SUFFIX = ".before-bbraft-swap"
MIN_BYTES = 64 * MIB
# The boot waits this long for a missing disk; systemd's default is 90 s.
TIMEOUT = "x-systemd.device-timeout=10s"
CRYPT_OPTIONS = "swap,offset=%d,cipher=aes-xts-plain64,size=512,nofail,%s" % (MARKER_BYTES // 512, TIMEOUT)
BLKDISCARD = 0x1277
PAGE = 4096


class SwapError(Exception):
    """A reason not to go on, worded for the operator."""


def step(name):
    """Called after each step; tests replace it to stop there."""


def run(*argv):
    p = subprocess.run(argv, capture_output=True, text=True, env=dict(os.environ, LC_ALL="C"))
    if p.returncode != 0:
        raise SwapError("%s: exit %d: %s" % (" ".join(argv), p.returncode, (p.stderr or p.stdout).strip()))
    return p.stdout


def read(path):
    with open(path, encoding="utf-8", errors="surrogateescape") as f:
        return f.read()


def unescape(s):
    """Undoes the octal escapes of fstab and /proc/swaps."""
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), s)


# --- fstab, crypttab, /proc ------------------------------------------------


def fstab_swaps(text):
    """The swap entries: [(line number, source, options)]."""
    out = []
    for i, line in enumerate(text.splitlines()):
        f = line.split()
        if line.lstrip().startswith("#") or len(f) < 3 or f[2] != "swap":
            continue
        out.append((i, unescape(f[0]), f[3] if len(f) > 3 else "defaults"))
    return out


def new_options(options, priority):
    keep = [o for o in options.split(",")
            if o and o not in ("defaults", "nofail", TIMEOUT) and not o.startswith("pri=")]
    if not any(o.startswith("x-systemd.device-timeout=") for o in keep):
        keep.append(TIMEOUT)
    return ",".join(keep + ["nofail", "pri=%d" % priority])


def edit_fstab(text, source, device, priority):
    """text with the entry for source naming device instead."""
    lines = text.splitlines()
    hits = [(i, o) for i, s, o in fstab_swaps(text) if s == source]
    if len(hits) != 1:
        raise SwapError("fstab has %d swap entries for %s, want one" % (len(hits), source))
    i, options = hits[0]
    lines[i] = "%s none swap %s 0 0" % (device, new_options(options, priority))
    return "\n".join(lines) + "\n"


def edit_crypttab(text, name, identity):
    """text with exactly one line for name, on the device with that marker."""
    return drop_crypttab(text, name) + "%s UUID=%s /dev/urandom %s\n" % (name, identity, CRYPT_OPTIONS)


def drop_crypttab(text, name):
    return "".join(l + "\n" for l in text.splitlines()
                   if l.lstrip().startswith("#") or l.split()[:1] != [name])


def crypttab_devices(text):
    """{name: device} of crypttab."""
    fields = [l.split() for l in text.splitlines() if l.strip() and not l.lstrip().startswith("#")]
    return {f[0]: f[1] for f in fields if len(f) > 1}


def parse_swaps(text):
    """/proc/swaps: {path: (used KiB, priority)}."""
    out = {}
    for line in text.splitlines()[1:]:
        f = line.split()
        out[unescape(f[0])] = (int(f[3]), int(f[4]))
    return out


def meminfo(text, key):
    return int(re.search(r"^%s:\s+(\d+) kB" % key, text, re.M).group(1))


def reserve_kib(total_kib, reserve_mib):
    return reserve_mib * 1024 if reserve_mib else max(1024 * 1024, total_kib // 10)


def check_memory(used_kib, text, reserve_mib):
    """Refuses a swapoff whose pages don't fit in free memory with a reserve."""
    available = meminfo(text, "MemAvailable")
    reserve = reserve_kib(meminfo(text, "MemTotal"), reserve_mib)
    if available < used_kib + reserve:
        raise SwapError(
            "not enough free memory to turn swap off: %d MiB are swapped out, %d MiB must stay free, "
            "but only %d MiB are available. Stop some sandboxes, or run this when the node is idle."
            % (used_kib // 1024, reserve // 1024, available // 1024))


def check_cgroups(root):
    """Refuses a swapoff that would push a cgroup over its memory.max."""
    for path in glob.iglob(os.path.join(root, "**", "memory.swap.current"), recursive=True):
        d = os.path.dirname(path)
        try:
            swapped = int(read(path))
            limit = read(os.path.join(d, "memory.max")).strip()
            if swapped == 0 or limit == "max":
                continue
            current = int(read(os.path.join(d, "memory.current")))
            stats = dict(l.split() for l in read(os.path.join(d, "memory.stat")).splitlines())
        except FileNotFoundError:
            continue  # the root, or a cgroup that just ended
        cache = int(stats.get("inactive_file", 0)) + int(stats.get("active_file", 0))
        if max(0, current - cache) + swapped > int(limit):
            raise SwapError(
                "turning swap off would kill processes of the cgroup %s: its %d MiB in swap don't fit "
                "below its memory limit" % (os.path.relpath(d, root), swapped // MIB))


# --- Signatures --------------------------------------------------------------


def swap_uuid(head):
    """The UUID in a swap header, or None when head is not one."""
    if head[PAGE - 10:PAGE] != b"SWAPSPACE2":
        return None
    return str(uuid.UUID(bytes=bytes(head[1036:1052])))


def marker_uuid(head):
    """The UUID of our marker, or None when head is not one."""
    sb = head[1024:2048]
    if sb[56:58] != b"\x53\xef" or sb[120:136].rstrip(b"\0") != MARKER_LABEL.encode():
        return None
    blocks, log_size = int.from_bytes(sb[4:8], "little"), int.from_bytes(sb[24:28], "little")
    if blocks * (1024 << log_size) != MARKER_BYTES:
        return None
    return str(uuid.UUID(bytes=bytes(sb[104:120])))


def mapper_name(identity):
    return PREFIX + identity.replace("-", "")[:8]


# --- The host ------------------------------------------------------------------


def block_devices():
    """lsblk as a flat list; each device has its children's names."""
    run("udevadm", "settle")  # lsblk takes the UUIDs from udev
    tree = json.loads(run("lsblk", "--json", "--bytes", "--output",
                          "PATH,MAJ:MIN,TYPE,UUID,LABEL,PARTUUID,PARTLABEL,MOUNTPOINTS"))
    flat = {}

    def walk(nodes):
        for n in nodes:
            children = n.pop("children", [])
            n["children"] = [c["path"] for c in children]
            flat.setdefault(n["maj:min"], n)
            walk(children)

    walk(tree["blockdevices"])
    return list(flat.values())


def is_crypt(majmin, sys="/sys"):
    """Whether all data of a block device passes through dm-crypt."""
    d = os.path.join(sys, "dev/block", majmin)
    try:
        if read(os.path.join(d, "dm/uuid")).startswith("CRYPT-"):
            return True
    except OSError:
        pass
    try:
        below = os.listdir(os.path.join(d, "slaves"))
    except OSError:
        return False
    return bool(below) and all(
        is_crypt(read(os.path.join(d, "slaves", b, "dev")).strip(), sys) for b in below)


def running_vms(proc="/proc"):
    """How many processes run a virtual machine: they hold a KVM VM, or are QEMU."""
    n = 0
    for d in glob.glob(os.path.join(proc, "[0-9]*")):
        links = [os.path.join(d, "exe")] + glob.glob(os.path.join(d, "fd", "*"))
        for link in links:
            try:
                target = os.readlink(link)
            except OSError:
                continue
            if target == "anon_inode:kvm-vm" or (
                    link.endswith("/exe") and os.path.basename(target).startswith("qemu-system-")):
                n += 1
                break
    return n


def majmin_of(path):
    s = os.stat(path)
    return "%d:%d" % (os.major(s.st_rdev), os.minor(s.st_rdev))


class Entry:
    """One swap entry of fstab and what it was found to be."""

    def __init__(self, source, options):
        self.source, self.options = source, options
        self.path = None     # device node or file
        self.state = None    # plain, marked, converted, encrypted, file or zram
        self.identity = None  # UUID of the swap or of the marker
        self.node = None     # type and number of the device node
        self.size = 0
        self.active = None   # (used KiB, priority)


def resolve(source, devices):
    tag, eq, value = source.partition("=")
    if eq and tag in ("UUID", "LABEL", "PARTUUID", "PARTLABEL"):
        hits = [d["path"] for d in devices if d.get(tag.lower()) == value.strip('"')]
        if len(hits) != 1:
            raise SwapError("%s in fstab names %d devices, want exactly one" % (source, len(hits)))
        return os.path.realpath(hits[0])
    if not source.startswith("/"):
        raise SwapError("swap entry %s in fstab: unknown kind of name" % source)
    if not os.path.exists(source):
        raise SwapError("swap entry %s in fstab does not exist" % source)
    return os.path.realpath(source)


def inspect(source, options, devices, swaps):
    e = Entry(source, options)
    if source.startswith("/dev/mapper/" + PREFIX):
        e.state, e.path = "converted", source
        if os.path.exists(source):
            real = os.path.realpath(source)
            e.active = swaps.get(real) or swaps.get(source)
        return e
    e.path = resolve(source, devices)
    e.active = swaps.get(e.path)
    s = os.lstat(e.path)
    if stat.S_ISBLK(s.st_mode):
        e.node = (stat.S_IFMT(s.st_mode), s.st_rdev)
        if os.path.basename(e.path).startswith("zram"):
            e.state = "zram"
            return e
        if is_crypt(majmin_of(e.path)):
            e.state = "encrypted"  # the operator's own encryption
            return e
        d = [x for x in devices if x["maj:min"] == majmin_of(e.path)]
        if len(d) != 1:
            raise SwapError("%s is not in lsblk" % e.path)
        # Our own device may be there already when an earlier run was cut off.
        others = [c for c in d[0]["children"] if not c.startswith("/dev/mapper/" + PREFIX)]
        if others:
            raise SwapError("%s holds other devices (%s)" % (e.path, ", ".join(others)))
        mounts = [m for m in d[0]["mountpoints"] if m and m != "[SWAP]"]
        if mounts:
            raise SwapError("%s is mounted at %s" % (e.path, ", ".join(mounts)))
    elif stat.S_ISREG(s.st_mode):
        where = os.stat(e.path).st_dev
        e.state = "encrypted" if is_crypt("%d:%d" % (os.major(where), os.minor(where))) else "file"
        return e
    else:
        raise SwapError("%s is neither a block device nor a file" % e.path)
    if "noauto" in options.split(","):
        raise SwapError("swap entry %s has the option noauto; remove the entry or the option" % source)

    fd = os.open(e.path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        head = os.pread(fd, PAGE, 0)
        e.size = os.lseek(fd, 0, os.SEEK_END)
    finally:
        os.close(fd)
    if e.size < MIN_BYTES:
        raise SwapError("%s has %d MiB, want at least %d" % (e.path, e.size // MIB, MIN_BYTES // MIB))
    found, e.identity = swap_uuid(head), None
    if found:
        e.state = "plain"
        kinds = run("wipefs", "--noheadings", "--parsable", "--output", "TYPE", e.path).split()
        if kinds != ["swap"]:
            raise SwapError("%s holds more than swap (%s); not touching it" % (e.path, ", ".join(kinds)))
    else:
        found = marker_uuid(head)
        if not found:
            raise SwapError("%s has no swap signature; not touching it" % e.path)
        e.state = "marked"
    if source.startswith("UUID=") and source[5:].strip('"').lower() != found:
        raise SwapError("%s has the UUID %s, not the one in fstab; not touching it" % (e.path, found))
    e.identity = found
    return e


def to_do(entries, p):
    """The entries that are not yet as asked for."""
    if p["state"] == "encrypted":
        return [e for e in entries if e.state in ("plain", "marked")]
    return [e for e in entries if e.state in ("converted", "marked")]


def survey(p):
    """Checks everything and returns all entries, those to change, and how many
    VMs keep them from being changed. It raises before any change."""
    swaps = parse_swaps(read("/proc/swaps"))
    devices = block_devices()
    entries = [inspect(s, o, devices, swaps) for _, s, o in fstab_swaps(read(p["fstab"]))]
    paths = [os.path.realpath(e.path) for e in entries]
    if len(set(paths)) != len(paths):
        raise SwapError("fstab names the same swap twice")
    for path in swaps:
        if os.path.realpath(path) not in paths and not os.path.basename(path).startswith("zram"):
            raise SwapError("%s is active swap but not in fstab; add it there or turn it off" % path)
    files = [e.path for e in entries if e.state == "file"]
    if files and p["state"] == "encrypted":
        raise SwapError(
            "swap file %s: a swap file cannot be encrypted safely, because the host would hang when memory runs out. "
            "Remove it (swapoff, overwrite and delete the file, delete its line in fstab) and use a swap partition. "
            "swap_encrypt=false leaves all swap plain" % ", ".join(files))
    todo = to_do(entries, p)
    names = [os.path.basename(e.path) if e.state == "converted" else mapper_name(e.identity)
             for e in entries if e.state in ("plain", "marked", "converted")]
    if len(set(names)) != len(names):
        raise SwapError("two swaps have the same UUID")
    missing = [e.path for e in entries if e.state == "converted"
               and os.path.basename(e.path) not in crypttab_devices(read_or_empty(p["crypttab"]))]
    if missing:
        raise SwapError("%s is in fstab but not in crypttab" % ", ".join(missing))
    vms = running_vms() if todo and not p["with_running_vms"] else 0
    if todo and not vms:
        if p["state"] == "encrypted" and re.search(r"(^|\s)resume=(?!none\b)\S", read("/proc/cmdline")):
            raise SwapError("the kernel command line has resume=: this host hibernates to swap, which needs a fixed key")
        check_room([e.active for e in todo], p["reserve_mib"])
    return entries, todo, vms


def check_room(active, reserve_mib):
    """Refuses a swapoff that memory has no room for. active is (used KiB,
    priority) of each swap to turn off, or None for one that is not on."""
    used = [a[0] for a in active if a]
    if used:
        check_memory(sum(used), read("/proc/meminfo"), reserve_mib)
        check_cgroups("/sys/fs/cgroup")


# --- Changes -------------------------------------------------------------------


def read_or_empty(path):
    try:
        return read(path)
    except FileNotFoundError:
        return ""


def replace_file(path, text, mode=0o644):
    """Replaces path at once, keeping owner and mode."""
    path = os.path.realpath(path)
    fd, tmp = tempfile.mkstemp(prefix=".bbraft-", dir=os.path.dirname(path))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", errors="surrogateescape") as f:
            f.write(text)
            try:
                s = os.stat(path)
                os.fchown(f.fileno(), s.st_uid, s.st_gid)
                mode = stat.S_IMODE(s.st_mode)
            except FileNotFoundError:
                pass
            os.fchmod(f.fileno(), mode)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        os.unlink(tmp)
        raise
    d = os.open(os.path.dirname(path), os.O_RDONLY)
    try:
        os.fsync(d)
    finally:
        os.close(d)


def open_exclusive(e):
    """Opens the swap for writing and checks again, on this descriptor, that it
    is what was inspected. O_EXCL makes the kernel refuse a device in use."""
    try:
        fd = os.open(e.path, os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_EXCL)
    except OSError as err:
        raise SwapError("open %s: %s" % (e.path, err.strerror))
    s, head = os.fstat(fd), os.pread(fd, PAGE, 0)
    found = swap_uuid(head) if e.state == "plain" else marker_uuid(head)
    if (stat.S_IFMT(s.st_mode), s.st_rdev) != e.node or found != e.identity or os.lseek(fd, 0, os.SEEK_END) != e.size:
        os.close(fd)
        raise SwapError("%s changed since it was checked; not touching it" % e.path)
    return fd


def write_all(fd, data, offset):
    view = memoryview(data)
    while view:
        n = os.pwrite(fd, view, offset)
        view, offset = view[n:], offset + n


def erase(fd, e):
    """Overwrites all but the first MiB once, then discards it."""
    import fcntl
    zeros, offset = bytes(4 * MIB), MARKER_BYTES
    while offset < e.size:
        n = min(len(zeros), e.size - offset)
        write_all(fd, zeros if n == len(zeros) else zeros[:n], offset)
        offset += n
        if offset % (256 * MIB) < n:
            os.fsync(fd)  # keeps the page cache small on a busy host
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
    os.fsync(fd)
    span = (MARKER_BYTES).to_bytes(8, "little") + (e.size - MARKER_BYTES).to_bytes(8, "little")
    try:
        fcntl.ioctl(fd, BLKDISCARD, span)
    except OSError:
        pass  # a disk without discard keeps the zeros


def marker_image(identity):
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "marker")
        with open(path, "wb") as f:
            f.truncate(MARKER_BYTES)
        run("mkfs.ext2", "-q", "-F", "-m", "0", "-L", MARKER_LABEL, "-U", identity, path)
        with open(path, "rb") as f:
            image = f.read()
    if len(image) != MARKER_BYTES or marker_uuid(image[:PAGE]) != identity:
        raise SwapError("mkfs.ext2 did not make the expected marker")
    return image


def write_marker(fd, image):
    # The first page holds both signatures, the swap's and the marker's: it
    # goes last, in one write, so that one of them is always whole.
    write_all(fd, image[PAGE:], PAGE)
    os.fsync(fd)
    write_all(fd, image[:PAGE], 0)
    os.fsync(fd)


def activate(name, priority):
    device = "/dev/mapper/" + name
    run("systemctl", "daemon-reload")
    run("systemctl", "start", "systemd-cryptsetup@%s.service" % name)
    run("udevadm", "settle")
    run("systemctl", "start", "dev-mapper-%s.swap" % name)
    real = os.path.realpath(device)
    if not is_crypt(majmin_of(real)):
        run("swapoff", real)
        raise SwapError("%s is not encrypted; turned it off" % device)
    swaps = parse_swaps(read("/proc/swaps"))
    if (swaps.get(real) or swaps.get(device) or (0, None))[1] != priority:
        raise SwapError("%s is not active with priority %d" % (device, priority))


def copies(p):
    return [p["fstab"] + COPY_SUFFIX, p["crypttab"] + COPY_SUFFIX]


def keep_copies(p):
    """Keeps both files as they were before the first change, until the host
    has started once after the last one: their time is that of the last run
    that changed something (see drop_copies)."""
    for path, copy in zip((p["fstab"], p["crypttab"]), copies(p)):
        if os.path.exists(copy):
            os.utime(copy)
        else:
            replace_file(copy, read_or_empty(path))


def drop_copies(p, entries):
    """Removes copies from before this boot once all swap is as asked for."""
    boot = int(re.search(r"^btime (\d+)", read("/proc/stat"), re.M).group(1))
    old = [c for c in copies(p) if os.path.exists(c)]
    if not old or any(os.stat(c).st_mtime >= boot for c in old) or not all(
            e.active for e in entries if e.state in ("plain", "converted")):
        return False
    for c in old:
        os.unlink(c)
    return True


def close_crypt(name):
    real = os.path.realpath("/dev/mapper/" + name)
    if real in parse_swaps(read("/proc/swaps")):
        run("swapoff", real)
    run("systemctl", "stop", "systemd-cryptsetup@%s.service" % name)
    run("udevadm", "settle")
    if os.path.exists("/dev/mapper/" + name):
        raise SwapError("/dev/mapper/%s is still there after it was stopped" % name)


def check_marker(e, p, devices):
    """Finds the device behind a converted entry by its marker."""
    name = os.path.basename(e.path)
    back = inspect(crypttab_devices(read_or_empty(p["crypttab"]))[name], e.options, devices, {})
    if back.state != "marked" or mapper_name(back.identity) != name:
        raise SwapError("%s doesn't hold our marker; not touching it" % back.path)
    return back


def revert(e, p, devices):
    """Turns one entry back into plain swap."""
    crypttab = read_or_empty(p["crypttab"])
    if e.state == "converted":
        name, back = os.path.basename(e.path), check_marker(e, p, devices)
    else:
        name, back = mapper_name(e.identity), e
    if os.path.exists("/dev/mapper/" + name):
        if e.active:
            check_room([e.active], p["reserve_mib"])
        close_crypt(name)
    step("off")
    device = "UUID=" + back.identity
    if e.source != device:
        replace_file(p["fstab"], edit_fstab(read(p["fstab"]), e.source, device, p["priority"]))
    step("fstab")
    replace_file(p["crypttab"], drop_crypttab(crypttab, name))
    run("systemctl", "daemon-reload")
    step("crypttab")
    os.close(open_exclusive(back))
    run("mkswap", "--force", "--uuid", back.identity, back.path)
    step("mkswap")
    run("udevadm", "trigger", "--action=change", "--settle", back.path)
    run("swapon", "--priority", str(p["priority"]), back.path)
    step("on")


def convert(e, p):
    """Converts one entry. Only open_exclusive's refusal leaves it unchanged."""
    name = mapper_name(e.identity)
    if e.state == "plain":
        image = marker_image(e.identity)  # nothing is off yet if this fails
        if e.active:
            check_room([e.active], p["reserve_mib"])
            run("swapoff", e.path)
        step("off")
        try:
            fd = open_exclusive(e)
        except SwapError:
            if e.active:
                run("swapon", "--priority", str(e.active[1]), e.path)
            raise
        try:
            erase(fd, e)
            step("erase")
            write_marker(fd, image)
        finally:
            os.close(fd)
        step("marker")
        run("udevadm", "trigger", "--action=change", "--settle", e.path)
    replace_file(p["crypttab"], edit_crypttab(read_or_empty(p["crypttab"]), name, e.identity))
    step("crypttab")
    replace_file(p["fstab"], edit_fstab(read(p["fstab"]), e.source, "/dev/mapper/" + name, p["priority"]))
    step("fstab")
    activate(name, p["priority"])
    step("on")


def apply(p, check_only):
    """Runs the module; returns its result."""
    entries, todo, vms = survey(p)
    result = {"swaps": {e.source: e.state for e in entries}, "todo": [e.source for e in todo],
              "changed": bool(todo) and not vms, "warnings": [], "skipped_for_vms": vms, "copies": []}
    if check_only:
        return result
    if vms:
        todo = []
    done = []
    if todo:
        keep_copies(p)
    devices = block_devices()
    for e in todo:
        try:
            if p["state"] == "encrypted":
                convert(e, p)
            else:
                revert(e, p, devices)
        except SwapError as err:
            raise SwapError(
                "%s: %s. Done before it: %s. The old files are kept as %s. Run the role again after fixing this."
                % (e.source, err, ", ".join(done) or "none", " and ".join(copies(p))))
        done.append(e.source)
    if not todo and not vms:
        for e in entries:
            if e.state == "converted" and not e.active:
                try:
                    check_marker(e, p, devices)  # or systemd waits for a missing disk
                    activate(os.path.basename(e.path), p["priority"])
                    result["changed"] = True
                except SwapError as err:
                    result["warnings"].append("%s is not active, the host runs without it: %s" % (e.path, err))
        result["changed"] = drop_copies(p, entries) or result["changed"]
    result["copies"] = [c for c in copies(p) if os.path.exists(c)]
    return result


def reactivate(p):
    """Turns all swap off and on, so that new priorities apply, or says why
    they have to wait for the next boot."""
    vms = 0 if p["with_running_vms"] else running_vms()
    if vms:
        return {"changed": False, "msg": "%d VMs run on this host: new swap priorities apply at the next boot" % vms}
    try:
        check_room(parse_swaps(read("/proc/swaps")).values(), p["reserve_mib"])
    except SwapError as err:
        return {"changed": False, "msg": "new swap priorities apply at the next boot: %s" % err}
    run("swapoff", "--all")
    run("swapon", "--all")
    return {"changed": True, "msg": "swap is on with its new priorities"}


def main():
    from ansible.module_utils.basic import AnsibleModule

    module = AnsibleModule(
        argument_spec=dict(
            state=dict(choices=["encrypted", "plain"], default="encrypted"),
            priority=dict(type="int", required=True),
            with_running_vms=dict(type="bool", default=False),
            reserve_mib=dict(type="int", default=0),
            check_only=dict(type="bool", default=False),
            reactivate=dict(type="bool", default=False),
            fstab=dict(type="path", default="/etc/fstab"),
            crypttab=dict(type="path", default="/etc/crypttab"),
        ),
        supports_check_mode=True,
    )
    p = module.params
    try:
        if p["reactivate"]:
            module.exit_json(**({"changed": True, "msg": "not checked in check mode"} if module.check_mode else reactivate(p)))
        result = apply(p, module.check_mode or p["check_only"])
    except SwapError as err:
        module.fail_json(msg=str(err))
    warnings = result.pop("warnings")
    for w in warnings:
        module.warn(w)
    module.exit_json(**result)


if __name__ == "__main__":
    main()
