"""One private Spring process per worker. The child exits on parent-pipe EOF."""

import atexit
from concurrent.futures import Future, ThreadPoolExecutor
from itertools import count
import json
import os
from pathlib import Path
from queue import Queue
import subprocess
import shutil
import tempfile
import time
from zipfile import BadZipFile, ZipFile
from threading import BoundedSemaphore, Lock, Thread
from uuid import uuid4

from fqdb.util import FQDBError


def _native_timeout(payload):
    # The Java wait operation has its own deadline. Give it time to send its final status.
    timeout = float(os.environ.get("FQDB_NATIVE_TIMEOUT", "1800"))
    requested = payload.get("args", {}).get("timeout")
    if isinstance(requested, (int, float)):
        timeout = max(timeout, requested + 30)
    if not 0 < timeout < float("inf"):
        raise ValueError("FQDB_NATIVE_TIMEOUT must be positive and finite")
    return timeout


class CoreUnavailable(FQDBError):
    """A missing or unusable dashboard runtime with an operator-facing remedy."""


_RESPONSE_TIMEOUT = 60
_source_cache = None
_source_jars = {}


def _clean_source_jars():
    if _source_cache is not None:
        shutil.rmtree(_source_cache, ignore_errors=True)


atexit.register(_clean_source_jars)


def _source_jar(path):
    """Keep a development JVM's lazy class loads independent of subsequent Maven builds."""
    global _source_cache
    if _source_cache is None:
        _source_cache = Path(tempfile.mkdtemp(prefix="fqdb-core-"))
    for attempt in range(10):
        try:
            stat = path.stat()
            key = (stat.st_ino, stat.st_mtime_ns, stat.st_size)
            if key in _source_jars:
                return _source_jars[key]
            copy = _source_cache / f"core-{len(_source_jars)}.jar"
            shutil.copyfile(path, copy)
            with ZipFile(copy) as archive:
                # Maven first writes a plain JAR, then replaces it with the executable Spring archive.
                manifest = archive.read("META-INF/MANIFEST.MF")
                if b"Main-Class: " not in manifest or b"Start-Class: org.freequantdb.CoreApplication" not in manifest:
                    raise BadZipFile("Executable JAR has not been repackaged yet")
            if path.stat().st_mtime_ns == stat.st_mtime_ns:
                _source_jars[key] = copy
                return copy
        except (FileNotFoundError, BadZipFile, KeyError):
            pass
        time.sleep(0.15 * (attempt + 1))
    raise CoreUnavailable("Maven 正在构建工作台，请等待构建结束后重试。")


def _command():
    package = Path(__file__).resolve().parents[1]
    jar = package / "_jvm" / "fqdb-core.jar"
    options = []
    if not jar.is_file() and package.parent.name == "src":
        built = package.parents[2] / "backend" / "target" / "fqdb-core.jar"
        if built.is_file():
            # Only this SDK process owns the temporary copy. A detached service
            # must still be able to launch another root after the CLI exits.
            options.append(f"-Dfqdb.service.jar={built}")
            jar = _source_jar(built)
    if not jar.is_file():
        raise CoreUnavailable("找不到 fqdb-core.jar。源码开发请先运行 mvn -f backend/pom.xml package。")
    executable = "java.exe" if os.name == "nt" else "java"
    bundled = jar.parent / "runtime" / "bin" / executable
    if not bundled.is_file():
        # An editable checkout uses the build toolchain. Installed distributions carry their own runtime.
        if package.parent.name == "src":
            java = shutil.which(executable)
        else:
            java = None
        if java is None:
            raise CoreUnavailable("安装包缺少 Java 运行环境，请重新安装当前平台的 fqdb。")
    else:
        java = str(bundled)
    return [java, "-XX:+ExitOnOutOfMemoryError", *options, "-jar", str(jar)]


class _Channel:
    """Multiplex reads and management decisions without holding the BT owner behind a calendar read."""

    def __init__(self, native=None):
        self.callbacks = None
        self.native = None
        if native is not None:
            self.bind_native(native)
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

    def bind_native(self, native):
        self.native = native
        self.callbacks = ThreadPoolExecutor(max_workers=16, thread_name_prefix="fqdb-native")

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
                    if number.startswith(b"!") and self.callbacks is not None:
                        self.callbacks.submit(self._callback, number, result)
                        continue
                    with self.lock:
                        reply = self.pending.pop(int(number), None)
                    if reply is not None:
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

    def _callback(self, number, request):
        try:
            status, value = self.native(request["operation"], request["args"])
            reply = json.dumps({"status": status, "value": value}, ensure_ascii=False, allow_nan=False,
                               separators=(",", ":")).encode()
        except Exception as error:
            reply = json.dumps({"status": 400, "value": {"error": str(error), "type": type(error).__name__}}).encode()
        self.outgoing.put(number + b"\t" + reply + b"\n")

    def request(self, payload, *, native=False):
        timeout = _native_timeout(payload) if native else _RESPONSE_TIMEOUT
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
            response = reply.result(timeout=timeout)
        except TimeoutError as error:
            # Dispatch already occurred. A late response belongs only to this request,
            # while the same JVM still owns other requests and the live torrent session.
            with self.lock:
                self.pending.pop(number, None)
            raise CoreUnavailable("Java 请求等待超时，后台仍可能继续执行。") from error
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
        if self.callbacks is not None:
            self.callbacks.shutdown(wait=False, cancel_futures=True)
        self.writer.join(timeout=2)
        self.reader.join(timeout=2)


class CoreProcess:
    def __init__(self):
        self._lock = Lock()
        self._channel = None
        self._stopping = False
        self._codec_callbacks = {}
        self._management_capacity = BoundedSemaphore(8)
        self._catalog_capacity = BoundedSemaphore(8)
        self._native_wait_capacity = BoundedSemaphore(32)
        self._calendars = [Lock() for _ in range(16)]

    def after_fork(self):
        # The JVM and its pipe threads belong to the parent. Keep inherited file objects
        # inert without taking locks that a vanished parent thread might have held.
        global _source_cache, _source_jars
        channel = self._channel
        if channel is not None:
            null = os.open(os.devnull, os.O_RDWR)
            try:
                for stream in (channel.process.stdin, channel.process.stdout):
                    if stream is not None and not stream.closed:
                        os.dup2(null, stream.fileno())
                channel.process.returncode = 0
            finally:
                os.close(null)
        _source_cache, _source_jars = None, {}
        self.__init__()

    def abort(self):
        """Stop this process's private runtime immediately after losing its storage."""
        with self._lock:
            self._stopping = True
            channel = self._channel
        if channel is not None and channel.process.poll() is None:
            channel.process.kill()
            channel.process.wait(timeout=5)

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
                self._channel = _Channel(self._dispatch)
            return self._channel

    def register_codec_callback(self, callback):
        identity = uuid4().hex
        with self._lock:
            self._codec_callbacks[identity] = callback
        return identity

    def unregister_codec_callback(self, identity):
        with self._lock:
            self._codec_callbacks.pop(identity, None)

    def _dispatch(self, operation, args):
        if operation == "publication.codec":
            with self._lock:
                callback = self._codec_callbacks.get(args.get("callback"))
            if callback is None:
                return 410, {"error": "Job execution bridge is unavailable"}
            return 200, callback(args)
        raise FQDBError("Unknown SDK callback")

    def coverage(self, snapshot, today, window, receiving=None):
        generation = snapshot.generation
        with self._calendars[hash(generation) % len(self._calendars)]:
            params = {"generation": generation, "today": today.isoformat(), **window}
            if activity := snapshot.activity_delta(receiving):
                params["activity"] = activity
            return self.call(params, snapshot=snapshot)

    def call(self, params, *, snapshot=None, wait_for_native=False):
        if wait_for_native:
            capacity = self._native_wait_capacity
        else:
            capacity = self._management_capacity if snapshot is None else self._catalog_capacity
        with capacity:
            for attempt in range(2):
                channel = self.warm()
                try:
                    result = channel.request(params, native=True) if wait_for_native else channel.request(params)
                    if snapshot is not None and result.get("needs_snapshot"):
                        result = channel.request(params | snapshot.payload)
                    return result
                except OSError as exc:
                    with self._lock:
                        if self._channel is channel:
                            channel.close()
                            self._channel = None
                    # Once written to the pipe an operation may already have committed.
                    if attempt or (snapshot is None and params.get("operation") not in {
                        "worker.endpoint", "worker.logs", "storage.task_list", "catalog.location",
                    }):
                        raise CoreUnavailable("Java 工作台内核连接中断，请检查操作结果和工作台日志。") from exc


core = CoreProcess()
atexit.register(core.close)
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=core.after_fork)


def manage(operation, arguments):
    """Submit a management decision from a native adapter, the SDK or the workbench."""
    return core.call({"kind": "management", "operation": operation, "args": arguments})


def wait_native_job(operation, arguments):
    """Wait for the Java reply while regular management requests keep running."""
    return core.call({"kind": "management", "operation": operation, "args": arguments}, wait_for_native=True)
