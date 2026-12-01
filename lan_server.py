"""Принимаем запросы по сети и передаём их серверу через файл."""

import argparse
import os
from pathlib import Path
import signal
import socketserver
import stat
import subprocess
import sys
from threading import BoundedSemaphore
import time

from client import (
    ExchangeError, ExchangeTimeout, IdInUse, consume_responses, enqueue, pause_until,
)
from lan_protocol import ID_RE, read_line

POLL = 0.02
MAX_CLIENTS = 64
READ_TIMEOUT = 3.0
EXCHANGE_TIMEOUT = 4.0


def exchange_file(path: Path, request_id: bytes, command: bytes = b"ping") -> bytes:
    deadline = time.monotonic() + EXCHANGE_TIMEOUT
    fd = os.open(path, os.O_RDWR | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ExchangeError("channel is not a regular file")
        enqueue(fd, [request_id.decode("ascii")], deadline, POLL, command.decode("ascii"))
        while time.monotonic() < deadline:
            for reply in consume_responses(fd, {request_id}, deadline, POLL):
                return b" ".join(reply)
            pause_until(deadline, POLL)
        raise ExchangeTimeout("no result before deadline")
    finally:
        os.close(fd)


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            self.exchange()
        except (ConnectionError, OSError):
            return

    def exchange(self):
        try:
            request = read_line(self.request, time.monotonic() + READ_TIMEOUT)
        except (TimeoutError, ValueError):
            return
        parts = request.split(b" ")
        if len(parts) != 3 or parts[0] != b"REQUEST" or not ID_RE.fullmatch(parts[1]):
            self.reply(b"ERROR - BAD_REQUEST")
            return
        _, request_id, command = parts
        if command.lower() != b"ping":
            self.reply(b"ERROR " + request_id + b" BAD_REQUEST")
            return

        try:
            result = exchange_file(self.server.channel, request_id, command)
        except IdInUse:
            result = b"ERROR " + request_id + b" ID_IN_USE"
        except ExchangeTimeout:
            result = b"ERROR " + request_id + b" TIMEOUT"
        except (ExchangeError, OSError) as exc:
            print(f"Ошибка файлового канала: {exc}", file=sys.stderr, flush=True)
            result = b"ERROR " + request_id + b" CHANNEL_ERROR"
        self.reply(result)

    def reply(self, result: bytes):
        self.request.settimeout(1)
        self.request.sendall(result + b"\n")


class Gateway(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    request_queue_size = MAX_CLIENTS
    timeout = 0.2

    def __init__(self, address, channel: Path):
        self.channel = channel
        self.slots = BoundedSemaphore(MAX_CLIENTS)
        super().__init__(address, Handler)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            try:
                request.settimeout(0.05)
                request.sendall(b"ERROR - BUSY\n")
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()


def main() -> int:
    parser = argparse.ArgumentParser(description="Сетевой вход сервера Ping / Pong.")
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--file", type=Path, default=Path("channel.txt"))
    parser.add_argument("--server", type=Path, default=Path("./server"))
    parser.add_argument("--workers", type=int, default=4, choices=range(1, 33), metavar="1..32")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("порт должен быть в диапазоне от 1 до 65535")

    stop = False

    def request_stop(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    channel = args.file.resolve()

    try:
        fd = os.open(channel, os.O_CREAT | os.O_RDWR | os.O_NONBLOCK, 0o600)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise OSError("канал должен быть обычным файлом")
        finally:
            os.close(fd)

        backend = None
        try:
            with Gateway((args.bind, args.port), channel) as gateway:
                backend = subprocess.Popen([str(args.server.resolve()), str(channel), str(args.workers)])
                print(f"Ping / Pong доступен на {args.bind}:{args.port}", flush=True)
                while not stop and backend.poll() is None:
                    gateway.handle_request()
            if not stop:
                print(f"C++-сервер завершился с кодом {backend.returncode}", file=sys.stderr)
                return 1
        finally:
            if backend is not None and backend.poll() is None:
                backend.terminate()
                try:
                    backend.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    backend.kill()
                    backend.wait()
    except OSError as exc:
        print(f"Не удалось запустить LAN-сервер: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
