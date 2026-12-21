"""Connect an isolated EasyTier seed to the running local fqdb BT listener."""

import argparse
import asyncio
import json
import os
import signal
import time
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener


def _read_bt_port(endpoint_file):
    endpoint = json.loads(endpoint_file.read_text())
    url = urlsplit(endpoint["url"])
    if (
        url.scheme != "http" or url.hostname != "127.0.0.1" or not url.port
        or url.username is not None or url.password is not None
        or url.path not in ("", "/") or url.query or url.fragment
    ):
        raise ValueError("The fqdb gateway is not on IPv4 loopback")
    # Only the local host bridge reads the token. The seed container receives a socket.
    request = Request(
        f"http://127.0.0.1:{url.port}/api/status",
        headers={"Authorization": "Bearer " + endpoint["token"]},
    )
    with build_opener(ProxyHandler({})).open(request, timeout=18) as response:
        status = json.load(response)
    port = status["listen_port"]
    if not status.get("provider") or type(port) is not int or not 1 <= port <= 65535 or port == url.port:
        raise ValueError("No active fqdb TCP seeder")
    return port


async def _copy(reader, writer):
    while data := await asyncio.wait_for(reader.read(64 * 1024), timeout=180):
        writer.write(data)
        await asyncio.wait_for(writer.drain(), timeout=18)
    writer.write_eof()


def _generation(path):
    info = path.stat()
    return info.st_ino, info.st_mtime_ns


async def _serve(endpoint_file, socket_path):
    stopper = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stopper.set)
    refresh_lock = asyncio.Lock()
    port = generation = None
    last_checked = 0
    clients = set()

    async def target_port(*, reconnect=False):
        nonlocal port, generation, last_checked
        current = _generation(endpoint_file)
        if generation == current and not reconnect:
            return port
        async with refresh_lock:
            current = _generation(endpoint_file)
            if generation != current or (reconnect and time.monotonic() - last_checked >= 15):
                candidate = await asyncio.to_thread(_read_bt_port, endpoint_file)
                if _generation(endpoint_file) != current:
                    raise OSError("fqdb restarted while checking its BT port")
                port, generation = candidate, current
                last_checked = time.monotonic()
            return port

    async def connect_bt():
        port = await target_port()
        try:
            return await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), timeout=4)
        except OSError:
            port = await target_port(reconnect=True)
            return await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), timeout=4)

    async def forward(reader, writer):
        bt_writer = None
        try:
            bt_reader, bt_writer = await connect_bt()
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(_copy(reader, bt_writer))
                tasks.create_task(_copy(bt_reader, writer))
        except* (OSError, RuntimeError, ValueError, KeyError):
            pass
        finally:
            writer.close()
            if bt_writer is not None:
                bt_writer.close()

    def accept(reader, writer):
        if len(clients) >= 128:
            writer.close()
            return
        task = asyncio.create_task(forward(reader, writer))
        clients.add(task)
        task.add_done_callback(clients.discard)

    await target_port()
    old_mask = os.umask(0o177)
    try:
        server = await asyncio.start_unix_server(accept, path=socket_path)
    finally:
        os.umask(old_mask)
    try:
        socket_path.chmod(0o600)
        async with server:
            await stopper.wait()
    finally:
        server.close()
        await server.wait_closed()
        for task in clients:
            task.cancel()
        await asyncio.gather(*clients, return_exceptions=True)
        socket_path.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", type=Path, required=True)
    parser.add_argument("--socket", type=Path, required=True)
    args = parser.parse_args()
    asyncio.run(_serve(args.endpoint, args.socket))
