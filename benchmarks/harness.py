"""What the scripts share: starting the programs, the shared memory between them and the simulated line."""
import mmap
import os
import statistics
import struct
import subprocess
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = f"{HERE}/artifacts"

# Places in the shared memory, which is an array of 64-bit numbers. The README explains them.
READY, WRITTEN, STOP, DELAY_COUNT, GAPS, WANTS_DELAYS, WINDOW, PAUSE, WANTS_MISSING, LATE_SUM, LATE_MAX = 0, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12
BYTES_READ, OBJECTS_READ, DIFFERENT_OBJECTS, FIRST_OBJECT, DELAYS = 16, 272, 528, 784, 1024
MAX_DELAYS = 1 << 20

# name: (command, draft, whether it needs the IPv4 adapter). MoQT.NET is there with the drafts of the others too.
MOQT_NET = ["dotnet", f"{OUT}/dotnet/Bench.dll"]
LIBRARIES = {
    "moqt-net": (MOQT_NET, 23, True),
    "moqt-net-22": (MOQT_NET, 22, True),
    "moqt-net-18": (MOQT_NET, 18, True),
    "moq-dev": ([f"{OUT}/moq-dev"], 22, True),
    "moq-rs": ([f"{OUT}/moq-rs"], 18, True),
    "go": ([f"{OUT}/go"], 23, False),
}

# What every library gets, so that they can be compared. The README says what they mean, and check.py looks whether it's true.
# The buffer is for each UDP socket and direction. Go asks for this much itself.
UDP_BUFFER = 7 << 20
EQUAL = {"congestion": "cubic", "stream-window": 4 << 20, "connection-window": 16 << 20, "streams": 1024, "max-packet": 1452}
SETTINGS = {"equal": EQUAL, "bbr": {**EQUAL, "congestion": "bbr"}, "defaults": {}}


class Shared:
    """The shared memory of one publisher and its subscribers."""

    def __init__(self, window, wants_delays=False, wants_missing=False):
        self._file = tempfile.NamedTemporaryFile(prefix="moqt-bench-", dir="/dev/shm")
        self._file.truncate(8 * (DELAYS + MAX_DELAYS))
        self._memory = mmap.mmap(self._file.fileno(), 0)
        self.path = self._file.name
        self[WINDOW] = window
        self[WANTS_DELAYS] = int(wants_delays)
        self[WANTS_MISSING] = int(wants_missing)

    def __getitem__(self, place):
        return struct.unpack_from("<Q", self._memory, 8 * place)[0]

    def __setitem__(self, place, value):
        struct.pack_into("<Q", self._memory, 8 * place, value)

    def values(self, place, count):
        return list(struct.unpack_from(f"<{count}Q", self._memory, 8 * place))

    def delays(self, first=0):
        """The delays from the given one on, in ms."""
        return [d / 1e6 for d in self.values(DELAYS + first, max(0, min(self[DELAY_COUNT], MAX_DELAYS) - first))]

    def close(self):
        self._memory.close()
        self._file.close()


class Programs:
    """The programs of one run. They end with the "with" block."""

    def __init__(self):
        self._log = tempfile.TemporaryFile("w+")
        self._link_log = tempfile.TemporaryFile("w+")
        self._processes = []
        self._shared = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        for shared in self._shared:
            shared[STOP] = 1
        time.sleep(0.1)
        for process in reversed(self._processes):
            if process.poll() is None:
                process.kill()
            process.wait()
        for shared in self._shared:
            shared.close()

    def shared(self, *args, **options):
        self._shared.append(Shared(*args, **options))
        return self._shared[-1]

    def _start(self, command, log, **options):
        self._processes.append(subprocess.Popen([str(part) for part in command], stdout=log, stderr=log, **options))
        return self._processes[-1]

    def link(self, delay, loss, mbit, buffer, ports, seed=0):
        """Starts the line. The ports are pairs: where it listens, and where the publisher does."""
        pairs = [f"{listen}:{server}" for listen, server in ports]
        command = [f"{OUT}/link", delay, loss, mbit, buffer, *pairs]
        return self._start(command, self._link_log, env=dict(os.environ, SEED=str(seed)))

    def start(self, library, role, port, shared, size, group, rate, subs=1, transport="quic", datagrams=False, settings=EQUAL):
        """Starts a publisher ("pub") or subscribers ("sub"), each side on processors of its own. What isn't in the settings stays at the library's default."""
        if library == "go" and settings.get("congestion") == "bbr":
            raise ValueError("Go only has Reno.")
        command, draft, needs_adapter = LIBRARIES[library]
        environment = dict(os.environ, DOTNET_CLI_TELEMETRY_OPTOUT="1", RUST_LOG="error")
        if needs_adapter:
            environment["LD_PRELOAD"] = f"{OUT}/ipv4.so"
            if settings:
                environment["UDP_BUFFER"] = str(UDP_BUFFER)
        arguments = {"port": port, "subs": subs, "size": size, "group": group, "rate": float(rate), "draft": draft,
                     "transport": transport, "datagrams": int(datagrams), "shm": shared.path, "cert": f"{OUT}/cert.pem", "key": f"{OUT}/key.pem", **settings}
        command = [*command, role, *(part for name, value in arguments.items() for part in (f"--{name}", value))]
        side = "publisher" if role == "pub" else "subscriber"
        return self._start(command, self._log, env=environment, preexec_fn=lambda: join_processors(side))

    def wait_until_sending(self, all_shared):
        deadline = time.time() + 20
        while any(shared[WRITTEN] == 0 for shared in all_shared):
            self.check()
            if time.time() > deadline:
                raise RuntimeError(f"It didn't start. {self.log()}")
            time.sleep(0.01)

    def check(self):
        if any(process.poll() is not None for process in self._processes):
            raise RuntimeError(f"A program ended too early. {self.log()}")

    def log(self):
        self._log.seek(0)
        return self._log.read().strip()[:1500]

    def link_counts(self):
        """For each flow: packets, lost, dropped by the full buffer, bytes, and the sum of the waits in ms."""
        self._link_log.seek(0)
        flows = {}
        for line in self._link_log.read().splitlines():
            words = line.split()
            if words[0] == "flow" and len(words) == 7:
                flows[int(words[1])] = [float(word) for word in words[2:]]
        return flows


def join_processors(side):
    """Moves this process to the processors of its side, if cpus.sh has set them up."""
    group = f"/sys/fs/cgroup/cpuset/moqt-bench-{side}/cgroup.procs"
    if os.path.exists(group):
        with open(group, "w") as file:
            file.write(str(os.getpid()))


def processors(side):
    """The processors of a side, like "0-1", or nothing if cpus.sh hasn't set them up."""
    path = f"/sys/fs/cgroup/cpuset/moqt-bench-{side}/cpuset.cpus"
    if not os.path.exists(path):
        return ""
    with open(path) as file:
        return file.read().strip()


def cpu_seconds(process):
    with open(f"/proc/{process.pid}/stat") as file:
        fields = file.read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def peak_memory(process):
    """The most memory that the process has had, in MB."""
    with open(f"/proc/{process.pid}/status") as file:
        return next(int(line.split()[1]) / 1024 for line in file if line.startswith("VmHWM"))


def percentile(values, share):
    values = sorted(values)
    return round(values[min(len(values) - 1, int(len(values) * share))], 2) if values else None


def spread(values, form="{:,.1f}"):
    """The median, with the lowest and the highest in brackets."""
    return f"{form.format(statistics.median(values))} ({form.format(min(values))} to {form.format(max(values))})"
