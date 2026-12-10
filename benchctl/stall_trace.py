"""Linux tracefs observer for a snapshots-off diagnostic on a disposable runner."""

from __future__ import annotations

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
TRACE_LIMIT = 384 * 1024 ** 2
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


def drain_trace(fd: int, output: Path, stop) -> tuple[int, int]:
    written = discarded = 0
    with gzip.open(output, "xb", compresslevel=1) as stream:
        while True:
            ready, _, _ = select.select([fd, sys.stdin], [], [], 1)
            if sys.stdin in ready:
                stop()
                break
            if fd in ready:
                try:
                    chunk = os.read(fd, 256 * 1024)
                except BlockingIOError:
                    continue
                retained = chunk[:max(0, TRACE_LIMIT - written)]
                stream.write(retained)
                written += len(retained)
                discarded += len(chunk) - len(retained)
        while select.select([fd], [], [], 0)[0]:
            try:
                chunk = os.read(fd, 256 * 1024)
            except BlockingIOError:
                break
            if not chunk:
                break
            retained = chunk[:max(0, TRACE_LIMIT - written)]
            stream.write(retained)
            written += len(retained)
            discarded += len(chunk) - len(retained)
    return written, discarded


def collect(output: Path, data: Path, nodes: dict[int, int]) -> None:
    result = {"schema": 1, "status": "unavailable", "enabled_events": [], "event_errors": {}}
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
        (instance / "buffer_size_kb").write_text("4096")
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
        fd = os.open(instance / "trace_pipe", os.O_RDONLY | os.O_NONBLOCK)
        try:
            result["start_clock"] = clock_sample()
            with tempfile.TemporaryDirectory(dir="/dev/shm", prefix="raft-bench-trace-") as spare:
                spool = Path(spare) / "stall-kernel.trace.gz"
                control.write_text("1")
                ready = True
                print("ready", flush=True)
                written, discarded = drain_trace(fd, spool, lambda: control.write_text("0"))
                result.update(end_clock=clock_sample(), bytes=written, discarded_bytes=discarded,
                              spool="tmpfs")
                shutil.copyfile(spool, output / spool.name)
        finally:
            os.close(fd)
        result["per_cpu"] = {
            path.parent.name: path.read_text() for path in (instance / "per_cpu").glob("cpu*/stats")
        }
        result["status"] = "captured"
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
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
            self.process.wait(timeout=15)
            self.process = None

    def __exit__(self, *exc) -> None:
        self.stop()
        self.unavailable("kernel trace observer exited without a receipt")


if __name__ == "__main__":
    collect(Path(sys.argv[1]), Path(sys.argv[2]), {int(node): pid for node, pid in json.loads(sys.argv[3]).items()})
