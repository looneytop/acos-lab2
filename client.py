#!/usr/bin/env python3
"""Send ping requests and consume matching pong responses in a shared file."""

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
import errno
import fcntl
import os
import re
import signal
import stat
import sys
import time
from uuid import uuid4

MAX_FILE_BYTES = 64 * 1024
QUEUE_LIMIT = 256
BATCH_SIZE = 32
ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,64}")


class ExchangeError(Exception):
    """The exchange cannot proceed."""


@contextmanager
def file_lock(fd: int, deadline: float, poll: float) -> Iterator[None]:
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ExchangeError("истекло время ожидания блокировки файла")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except OSError as error:
            if error.errno not in (errno.EACCES, errno.EAGAIN):
                raise
        time.sleep(min(poll, remaining))
    try:
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)


def read_lines(fd: int) -> list[bytes]:
    size = os.fstat(fd).st_size
    if size > MAX_FILE_BYTES:
        raise ExchangeError("размер общего файла превышает 64 КиБ")

    data = bytearray()
    while len(data) < size:
        chunk = os.pread(fd, min(65536, size - len(data)), len(data))
        if not chunk:
            raise ExchangeError("размер файла изменился во время чтения")
        data.extend(chunk)

    if not data:
        return []
    if not data.endswith(b"\n"):
        raise ExchangeError("последняя строка общего файла не заканчивается LF")
    return bytes(data[:-1]).split(b"\n")


def write_at(fd: int, data: bytes, offset: int) -> None:
    remaining = memoryview(data)
    while remaining:
        written = os.pwrite(fd, remaining, offset)
        if written == 0:
            raise ExchangeError("не удалось продолжить запись в общий файл")
        offset += written
        remaining = remaining[written:]


@contextmanager
def finish_write() -> Iterator[None]:
    # Finish an in-place update before handling Ctrl+C.
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT})
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)


def enqueue(fd: int, ids: list[str], deadline: float, poll: float) -> float:
    encoded_ids = {request_id.encode("ascii") for request_id in ids}
    payload = "".join(f"REQUEST {rid} ping\n" for rid in ids).encode("ascii")
    while time.monotonic() < deadline:
        with file_lock(fd, deadline, poll):
            lines = read_lines(fd)
            for line in lines:
                fields = line.split()
                if len(fields) >= 2 and fields[1] in encoded_ids:
                    raise ExchangeError(
                        f"ID {fields[1].decode('ascii')} уже используется в файле"
                    )

            offset = os.fstat(fd).st_size
            if len(lines) + len(ids) <= QUEUE_LIMIT and offset + len(payload) <= MAX_FILE_BYTES:
                with finish_write():
                    write_at(fd, payload, offset)
                return time.monotonic()
        pause_until(deadline, poll)
    raise ExchangeError("очередь заполнена: истекло время ожидания свободного места")


def consume_responses(
    fd: int, pending: set[bytes], deadline: float, poll: float
) -> list[tuple[bytes, bytes, bytes]]:
    received = []
    with file_lock(fd, deadline, poll):
        kept = []
        seen = set()
        for line in read_lines(fd):
            fields = line.split(b" ")
            if len(fields) == 3:
                state, request_id, value = fields
                terminal = (state == b"RESPONSE" and value == b"pong") or (
                    state == b"ERROR" and value in (b"BAD_REQUEST", b"SERVER_RESTARTED")
                )
                if terminal and request_id in pending and request_id not in seen:
                    seen.add(request_id)
                    received.append((state, request_id, value))
                    continue
            kept.append(line)

        if received:
            # Keep the same inode so both processes continue locking the same file.
            data = b"".join(line + b"\n" for line in kept)
            with finish_write():
                write_at(fd, data, 0)
                os.ftruncate(fd, len(data))
    return received


def pause_until(deadline: float, poll: float) -> None:
    remaining = deadline - time.monotonic()
    if remaining > 0:
        time.sleep(min(poll, remaining))


def exchange(fd: int, ids: list[str], timeout: float, poll: float) -> int:
    sent_at = enqueue(fd, ids, time.monotonic() + timeout, poll)
    pending = {request_id.encode("ascii") for request_id in ids}
    deadline = sent_at + timeout
    successes = 0

    for request_id in ids:
        print(f"→ REQUEST {request_id} ping", flush=True)

    while pending:
        if time.monotonic() >= deadline:
            missing = ", ".join(rid.decode("ascii") for rid in sorted(pending))
            raise ExchangeError(f"тайм-аут ответа для ID {missing}")

        for state, request_id, value in consume_responses(fd, pending, deadline, poll):
            pending.remove(request_id)
            response = b" ".join((state, request_id, value)).decode("ascii")
            if state == b"ERROR":
                print(f"← {response}", file=sys.stderr, flush=True)
            else:
                successes += 1
                elapsed_ms = (time.monotonic() - sent_at) * 1000
                print(f"← {response} ({elapsed_ms:.1f} мс)", flush=True)

        if pending:
            pause_until(deadline, poll)
    return successes


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("ожидается целое число") from error
    if not 1 <= number <= 2_147_483_647:
        raise argparse.ArgumentTypeError("ожидается число от 1 до 2147483647")
    return number


def main() -> int:
    parser = argparse.ArgumentParser(description="Клиент ping/pong через общий файл.")
    parser.add_argument("ids", nargs="*", metavar="ID", help="явные ID запросов, например a1 b2")
    parser.add_argument("--count", type=positive_int, help="число запросов со случайными ID (по умолчанию 2)")
    parser.add_argument("--file", default="channel.txt", help="путь к общему файлу")
    parser.add_argument("--timeout-ms", type=positive_int, default=5000,
                        help="лимит ожидания публикации, затем ответа (по 5000 мс)")
    parser.add_argument("--poll-ms", type=positive_int, default=50,
                        help="интервал проверки файла (50 мс)")
    args = parser.parse_args()

    if args.ids and args.count is not None:
        parser.error("укажите явные ID либо --count")
    count = len(args.ids) if args.ids else (args.count or 2)
    if count > 10_000:
        parser.error("за один запуск допускается до 10000 запросов")
    ids = args.ids or [str(uuid4()) for _ in range(count)]
    for request_id in ids:
        if not ID_PATTERN.fullmatch(request_id):
            parser.error(f"недопустимый ID {request_id!r}: используйте 1–64 символа A–Z, a–z, 0–9, _ или -")
    if len(set(ids)) != len(ids):
        parser.error("ID запросов должны быть уникальными в пределах одного запуска")

    try:
        # O_NONBLOCK prevents an accidental FIFO path from blocking open().
        fd = os.open(args.file, os.O_RDWR | os.O_CREAT | os.O_NONBLOCK, 0o600)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ExchangeError("для обмена нужен обычный файл")
            successes = 0
            for start in range(0, count, BATCH_SIZE):
                successes += exchange(
                    fd, ids[start:start + BATCH_SIZE],
                    args.timeout_ms / 1000, args.poll_ms / 1000,
                )
        finally:
            os.close(fd)
    except KeyboardInterrupt:
        print("\nОбмен прерван.", file=sys.stderr)
        return 130
    except (OSError, ExchangeError) as error:
        print(f"Ошибка ({args.file}): {error}", file=sys.stderr)
        return 1

    print(f"Получено pong: {successes}/{count}")
    return 0 if successes == count else 1


if __name__ == "__main__":
    sys.exit(main())
