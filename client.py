#!/usr/bin/env python3
"""Send ping requests and consume matching pong responses in a shared file."""

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
import errno
import fcntl
import os
import re
import stat
import sys
import time

MAX_FILE_BYTES = 1024 * 1024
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
            # POSIX record lock from byte zero through EOF, including future bytes.
            fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 0, 0, os.SEEK_SET)
            break
        except OSError as error:
            if error.errno not in (errno.EACCES, errno.EAGAIN):
                raise
        time.sleep(min(poll, remaining))
    try:
        yield
    finally:
        fcntl.lockf(fd, fcntl.LOCK_UN, 0, 0, os.SEEK_SET)


def read_lines(fd: int) -> list[bytes]:
    size = os.fstat(fd).st_size
    if size > MAX_FILE_BYTES:
        raise ExchangeError("размер общего файла превышает 1 МиБ")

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


def enqueue(fd: int, ids: list[str], deadline: float, poll: float) -> float:
    encoded_ids = {request_id.encode("ascii") for request_id in ids}
    requests = "".join(f"REQUEST {request_id} ping\n" for request_id in ids)
    payload = requests.encode("ascii")

    with file_lock(fd, deadline, poll):
        lines = read_lines(fd)
        for line in lines:
            fields = line.split()
            if (len(fields) >= 2 and fields[0] in (b"REQUEST", b"RESPONSE")
                    and fields[1] in encoded_ids):
                request_id = fields[1].decode("ascii")
                raise ExchangeError(f"ID {request_id} уже используется в файле")

        offset = os.fstat(fd).st_size
        if offset + len(payload) > MAX_FILE_BYTES:
            raise ExchangeError("запросы не помещаются в общий файл (лимит 1 МиБ)")
        write_at(fd, payload, offset)
        return time.monotonic()


def consume_responses(
    fd: int, pending: dict[bytes, str], deadline: float, poll: float
) -> list[bytes]:
    received = []
    with file_lock(fd, deadline, poll):
        lines = read_lines(fd)
        kept = []
        seen = set()
        for line in lines:
            if line in pending:
                if line in seen:
                    raise ExchangeError(f"дублирующийся ответ для ID {pending[line]}")
                seen.add(line)
                received.append(line)
            else:
                kept.append(line)

        if received:
            # Keep the same inode so both processes continue locking the same file.
            data = b"".join(line + b"\n" for line in kept)
            write_at(fd, data, 0)
            os.ftruncate(fd, len(data))
    return received


def exchange(fd: int, ids: list[str], timeout: float, poll: float) -> None:
    sent_at = enqueue(fd, ids, time.monotonic() + timeout, poll)
    pending = {f"RESPONSE {request_id} pong".encode("ascii"): request_id
               for request_id in ids}
    deadline = sent_at + timeout

    for request_id in ids:
        print(f"→ REQUEST {request_id} ping", flush=True)

    while pending:
        if time.monotonic() >= deadline:
            raise ExchangeError(f"тайм-аут ответа для ID {', '.join(pending.values())}")

        try:
            received = consume_responses(fd, pending, deadline, poll)
        except ExchangeError as error:
            raise ExchangeError(
                f"{error}. Ожидаемые ID: {', '.join(pending.values())}"
            ) from error
        for line in received:
            del pending[line]
            elapsed_ms = (time.monotonic() - sent_at) * 1000
            print(f"← {line.decode('ascii')} ({elapsed_ms:.1f} мс)", flush=True)

        if not received:
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(poll, remaining))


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
    parser.add_argument("ids", nargs="*", metavar="ID", help="ID запросов (по умолчанию a1 b2)")
    parser.add_argument("--file", default="ipc.dat", help="путь к общему файлу")
    parser.add_argument("--timeout-ms", type=positive_int, default=5000,
                        help="лимит ожидания публикации, затем ответа (по 5000 мс)")
    parser.add_argument("--poll-ms", type=positive_int, default=50,
                        help="интервал проверки файла (50 мс)")
    args = parser.parse_args()

    ids = args.ids or ["a1", "b2"]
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
            exchange(fd, ids, args.timeout_ms / 1000, args.poll_ms / 1000)
        finally:
            os.close(fd)
    except KeyboardInterrupt:
        print("\nОбмен прерван.", file=sys.stderr)
        return 130
    except (OSError, ExchangeError) as error:
        print(f"Ошибка ({args.file}): {error}", file=sys.stderr)
        return 1

    print(f"Получено ответов: {len(ids)}/{len(ids)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
