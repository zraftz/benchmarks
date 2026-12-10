"""Linux tracefs observer for a snapshots-off diagnostic on a disposable runner."""

from __future__ import annotations

from contextlib import ExitStack
import gzip
import json
import os
from pathlib import Path
import select
import shutil
import subprocess
import sys
import tempfile
import time

TRACE_ROOT = Path("/sys/kernel/tracing")
RING_KIB_PER_CPU = 8192
CAPTURE_LIMIT = 4
SLOW_IO_NS = 30_000_000
WRITES = ("write", "writev", "pwrite64", "pwritev", "pwritev2")
SYNCS = ("fsync", "fdatasync")
SCHEDULER = ("sched_switch", "sched_wakeup", "sched_wakeup_new")


def clock_sample() -> dict:
    before = time.monotonic_ns()
    realtime = time.time_ns()
    after = time.monotonic_ns()
    return {"monotonic_ns": (before + after) // 2, "unix_ns": realtime,
            "uncertainty_ns": after - before}


def trace_devices(data: Path) -> list[tuple[int, int]]:
    device = data.stat().st_dev
    major, minor = os.major(device), os.minor(device)
    if major == 0:
        return []
    devices = {(major, minor)}
    sysfs = Path(f"/sys/dev/block/{major}:{minor}")
    if (sysfs / "partition").is_file():
        parent = sysfs.resolve().parent / "dev"
        if parent.is_file():
            devices.add(tuple(map(int, parent.read_text().strip().split(":"))))
    return sorted(devices)


def replica_tasks(data: Path, nodes: dict[int, int]) -> dict:
    result = {}
    for node, pid in nodes.items():
        proc = Path(f"/proc/{pid}")
        directory = (data / f"node-{node}").resolve()
        files = {}
        for fd in (proc / "fd").iterdir():
            try:
                target = Path(os.readlink(fd))
            except FileNotFoundError:
                continue
            if target.is_relative_to(directory):
                files[int(fd.name)] = str(target.relative_to(directory))
        result[node] = {"pid": pid, "threads": sorted(int(task.name) for task in (proc / "task").iterdir()),
                        "files": files}
    return result


def any_of(field: str, values) -> str:
    return " || ".join(f"{field} == {value}" for value in values)


def event_filters(tasks: dict, devices: list[tuple[int, int]]) -> dict[str, str]:
    tids = sorted(tid for replica in tasks.values() for tid in replica["threads"])
    sched_filter = any_of("prev_pid", tids) + " || " + any_of("next_pid", tids)
    device_filter = any_of("dev", [(major << 20) | minor for major, minor in devices])
    filters = {
        "sched/sched_switch": sched_filter,
        **{f"sched/{event}": any_of("pid", tids) for event in SCHEDULER[1:]},
        **{f"block/{event}": device_filter for event in ("block_rq_issue", "block_rq_complete")},
    }
    persistence = " || ".join(
        f'(({any_of("common_pid", replica["threads"])}) && ({any_of("fd", sorted(replica["files"]))}))'
        for replica in tasks.values() if replica["files"]
    )
    if persistence:
        for name in (*WRITES, *SYNCS):
            filters[f"syscalls/sys_enter_{name}"] = persistence
            filters[f"syscalls/sys_exit_{name}"] = any_of("common_pid", tids)
    return filters


def slowest_completed_call(logs, pids: set[int], start_ns: int, after_ns: int) -> dict | None:
    slowest = None
    longest = SLOW_IO_NS - 1
    for log in logs:
        while line := log.readline():
            if not line.endswith(b"\n"):
                log.seek(-len(line), os.SEEK_CUR)
                break
            if not line.startswith(b"durability-span "):
                continue
            span = json.loads(line.removeprefix(b"durability-span "))
            begin, end = span["start_unix_ns"], span["end_unix_ns"]
            if (span["process_id"] in pids and span["kind"].endswith(("_write", "_sync"))
                    and begin >= start_ns and end > after_ns and end - begin > longest):
                slowest, longest = span, end - begin
    return slowest


def retained_windows(snapshot: Path, spool: Path, output: Path, pids: set[int],
                     start_ns: int, stop) -> list[dict]:
    captures = {}
    after_ns = start_ns
    with ExitStack() as stack:
        logs = [stack.enter_context(path.open("rb"))
                for path in sorted((output / "cluster").glob("node-*-*.log"))]
        for log in logs:
            log.seek(0, os.SEEK_END)
        print("ready", flush=True)
        while True:
            finished = bool(select.select([sys.stdin], [], [], 0.025)[0])
            if finished:
                stop()
            span = slowest_completed_call(logs, pids, start_ns, after_ns)
            if span is not None or (finished and not captures):
                duration = 0 if span is None else span["end_unix_ns"] - span["start_unix_ns"]
                slot = min(range(CAPTURE_LIMIT), key=lambda i: captures.get(i, {}).get("duration_ns", -1))
                if slot not in captures or duration > captures[slot]["duration_ns"]:
                    before = clock_sample()
                    snapshot.write_text("1")
                    after = clock_sample()
                    after_ns = before["unix_ns"]
                    name = f"stall-kernel-{slot + 1}.trace.gz"
                    with snapshot.open("rb") as source, gzip.open(spool / name, "wb", compresslevel=1) as saved:
                        shutil.copyfileobj(source, saved, 256 * 1024)
                    captures[slot] = {"file": name, "trigger": span, "duration_ns": duration,
                                      "snapshot_before": before, "snapshot_after": after}
            if finished:
                break
    return sorted(captures.values(), key=lambda row: row["snapshot_before"]["monotonic_ns"])


def collect(output: Path, data: Path, nodes: dict[int, int]) -> None:
    result = {"schema": 2, "status": "unavailable", "enabled_events": [], "event_errors": {}}
    instance = TRACE_ROOT / "instances" / f"raft-bench-{os.getpid()}"
    ready = created = mounted = False
    try:
        if not (TRACE_ROOT / "instances").is_dir():
            subprocess.run(["mount", "-t", "tracefs", "nodev", str(TRACE_ROOT)],
                           check=True, capture_output=True, text=True, timeout=5)
            mounted = True
        instance.mkdir()
        created = True
        control = instance / "tracing_on"
        control.write_text("0")
        (instance / "trace_clock").write_text("mono")
        (instance / "buffer_size_kb").write_text(str(RING_KIB_PER_CPU))
        result.update(tasks=replica_tasks(data, nodes), devices=trace_devices(data), clock="mono")
        for event, expression in event_filters(result["tasks"], result["devices"]).items():
            path = instance / "events" / event
            try:
                if expression:
                    (path / "filter").write_text(expression)
                (path / "enable").write_text("1")
            except OSError as error:
                result["event_errors"][event] = str(error)
            else:
                result["enabled_events"].append(event)
        if not result["enabled_events"]:
            raise RuntimeError("no tracepoints were available")
        snapshot = instance / "snapshot"
        snapshot.write_text("1")
        result["start_clock"] = clock_sample()
        with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="raft-bench-trace-") as spare:
            spool = Path(spare)
            control.write_text("1")
            ready = True
            captures = retained_windows(snapshot, spool, output, set(nodes.values()),
                                        result["start_clock"]["unix_ns"],
                                        lambda: control.write_text("0"))
            result.update(end_clock=clock_sample(), captures=captures, spool="tmpfs",
                          ring_kib_per_cpu=RING_KIB_PER_CPU, trigger_threshold_ns=SLOW_IO_NS)
            for capture in captures:
                name = capture["file"]
                shutil.copyfile(spool / name, output / name)
        result["per_cpu"] = {
            path.parent.name: path.read_text() for path in (instance / "per_cpu").glob("cpu*/stats")
        }
        result["status"] = "captured"
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        result["error"] = str(error)
        if isinstance(error, subprocess.CalledProcessError):
            result["stderr"] = error.stderr
    finally:
        if created:
            try:
                (instance / "tracing_on").write_text("0")
                instance.rmdir()
            except OSError as error:
                result["cleanup_error"] = str(error)
        if mounted:
            unmount = subprocess.run(["umount", str(TRACE_ROOT)], capture_output=True, text=True)
            if unmount.returncode:
                result["unmount_error"] = unmount.stderr
        (output / "stall-kernel.json").write_text(json.dumps(result, indent=2) + "\n")
        if not ready:
            print("unavailable", flush=True)


class KernelStallTrace:
    def __init__(self, output: Path, data: Path, processes: dict) -> None:
        self.output = output
        self.data = data
        self.pids = {node: process.pid for node, process in processes.items()}
        self.process = None

    def __enter__(self):
        if sys.platform != "linux":
            self.unavailable("kernel stall capture requires Linux")
            return self
        try:
            with (self.output / "stall-kernel.log").open("xb") as log:
                self.process = subprocess.Popen(
                    ["sudo", "-n", sys.executable, str(Path(__file__).resolve()), str(self.output.resolve()),
                     str(self.data.resolve()), json.dumps(self.pids)],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log, text=True,
                )
            if not select.select([self.process.stdout], [], [], 15)[0]:
                self.stop()
                self.unavailable("kernel trace setup did not respond")
            elif self.process.stdout.readline().strip() != "ready":
                self.stop()
                self.unavailable("kernel trace setup failed; inspect stall-kernel.log")
        except OSError as error:
            self.stop()
            self.unavailable(str(error))
        return self

    def unavailable(self, error: str) -> None:
        try:
            with (self.output / "stall-kernel.json").open("x") as result:
                json.dump({"schema": 1, "status": "unavailable", "error": error}, result)
        except FileExistsError:
            pass

    def stop(self) -> None:
        if self.process is not None:
            self.process.stdin.close()
            self.process.stdout.close()
            self.process.wait(timeout=45)
            self.process = None

    def __exit__(self, *exc) -> None:
        self.stop()
        self.unavailable("kernel trace observer exited without a receipt")


if __name__ == "__main__":
    collect(Path(sys.argv[1]), Path(sys.argv[2]), {int(node): pid for node, pid in json.loads(sys.argv[3]).items()})
