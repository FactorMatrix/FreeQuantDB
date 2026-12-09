"""One private Spring process per worker. The child exits on parent-pipe EOF."""

import atexit
from concurrent.futures import Future
from itertools import count
import json
import os
from pathlib import Path
from queue import Queue
import subprocess
from threading import BoundedSemaphore, Lock, Thread

from fqdb.util import FQDBError


class CoreUnavailable(FQDBError):
    """A missing or unusable dashboard runtime with an operator-facing remedy."""


def _command():
    package = Path(__file__).resolve().parents[1]
    jar = package / "_jvm" / "fqdb-core.jar"
    if not jar.is_file() and package.parent.name == "src":
        jar = package.parents[2] / "backend" / "target" / "fqdb-core.jar"
    if not jar.is_file():
        raise CoreUnavailable("找不到 fqdb-core.jar。源码开发请先运行 mvn -f backend/pom.xml package。")
    executable = "java.exe" if os.name == "nt" else "java"
    bundled = jar.parent / "runtime" / "bin" / executable
    if not bundled.is_file():
        # An editable checkout uses the build toolchain. Installed distributions carry their own runtime.
        if package.parent.name == "src":
            import shutil
            java = shutil.which(executable)
        else:
            java = None
        if java is None:
            raise CoreUnavailable("安装包缺少 Java 运行环境，请重新安装当前平台的 fqdb。")
    else:
        java = str(bundled)
    return [java, "-XX:+ExitOnOutOfMemoryError", "-jar", str(jar)]


class _Channel:
    """Multiplex reads and management decisions without holding the BT owner behind a calendar read."""

    def __init__(self):
        self.process = subprocess.Popen(
            _command(), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        self.lock = Lock()
        self.ids = count(1)
        self.pending = {}
        self.outgoing = Queue()
        self.closed = False
        self.writer = Thread(target=self._write, name="fqdb-spring-write", daemon=True)
        self.reader = Thread(target=self._read, name="fqdb-spring-read", daemon=True)
        self.writer.start()
        self.reader.start()

    def _write(self):
        try:
            with self.process.stdin as stream:
                for wire in iter(self.outgoing.get, None):
                    stream.write(wire)
                    stream.flush()
        except OSError:
            self.process.kill()

    def _read(self):
        try:
            with self.process.stdout as stream:
                for line in stream:
                    number, payload = line.split(b"\t", 1)
                    result = json.loads(payload)
                    with self.lock:
                        reply = self.pending.pop(int(number))
                    reply.set_result(result)
        except (OSError, KeyError, ValueError):
            self.process.kill()
        finally:
            with self.lock:
                self.closed = True
                pending, self.pending = self.pending, {}
            for reply in pending.values():
                reply.set_exception(ConnectionError("Spring service disconnected"))
            self.outgoing.put(None)

    def request(self, payload):
        wire = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()
        with self.lock:
            if self.closed:
                raise ConnectionError("Spring service disconnected")
            number = next(self.ids)
            if payload.get("kind") != "management":
                number = -number
            self.pending[number] = reply = Future()
            self.outgoing.put(str(number).encode() + b"\t" + wire + b"\n")
        try:
            response = reply.result(timeout=60)
        except TimeoutError:
            self.process.kill()
            raise
        if "error" in response:
            raise FQDBError(response["error"])
        return response["result"]

    def close(self):
        self.outgoing.put(None)
        try:
            self.process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.writer.join(timeout=2)
        self.reader.join(timeout=2)


class CoreProcess:
    def __init__(self):
        self._lock = Lock()
        self._channel = None
        self._stopping = False
        self._management_capacity = BoundedSemaphore(8)
        self._catalog_capacity = BoundedSemaphore(8)
        self._calendars = [Lock() for _ in range(16)]

    def close(self):
        with self._lock:
            self._stopping = True
            if self._channel is not None:
                self._channel.close()
                self._channel = None

    def warm(self):
        with self._lock:
            if self._stopping:
                raise CoreUnavailable("工作台内核正在关闭。")
            if self._channel is None or self._channel.closed or self._channel.process.poll() is not None:
                if self._channel is not None:
                    self._channel.close()
                self._channel = _Channel()
            return self._channel

    def coverage(self, snapshot, today, window, receiving=None):
        generation = snapshot.version_for(receiving)
        with self._calendars[hash(generation) % len(self._calendars)]:
            params = {"generation": generation, "today": today.isoformat(), **window}
            return self.call(params, snapshot=snapshot, receiving=receiving)

    def call(self, params, *, snapshot=None, receiving=None):
        capacity = self._management_capacity if snapshot is None else self._catalog_capacity
        with capacity:
            for attempt in range(2):
                channel = self.warm()
                try:
                    result = channel.request(params)
                    if snapshot is not None and result.get("needs_snapshot"):
                        result = channel.request(params | snapshot.payload_for(receiving))
                    return result
                except OSError as exc:
                    if attempt:
                        raise CoreUnavailable("Java 工作台内核未能响应，请检查工作台日志。") from exc
                    with self._lock:
                        if self._channel is channel:
                            channel.close()
                            self._channel = None


core = CoreProcess()
atexit.register(core.close)


def manage(operation, arguments):
    """Submit a management decision from a native adapter, the SDK or the workbench."""
    return core.call({"kind": "management", "operation": operation, "args": arguments})
