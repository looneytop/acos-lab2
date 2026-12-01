"""Отправляем ping и забираем ответы со своими ID."""

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
import errno
import os
import re
import signal
import stat
import sys
import time
from uuid import uuid4

from lan_protocol import fetch_reply

if os.name == "posix":
    import fcntl

MAKS_BAIT = 64 * 1024
LIMIT_OCHEREDI = 256
RAZMER_PAKETA = 32
id_re = re.compile(r"[A-Za-z0-9_-]{1,64}")
command_re = re.compile(r"[A-Za-z0-9_-]{1,32}")


class ExchangeError(Exception):
    """Дальше продолжать обмен нельзя."""


class IdInUse(ExchangeError):
    """Такой ID уже есть в файле."""


class ExchangeTimeout(ExchangeError):
    """Не успели выполнить операцию с файлом."""


@contextmanager
def file_lock(deskr: int, srok: float, interval: float) -> Iterator[None]:
    while True:
        ostatok = srok - time.monotonic()
        if ostatok <= 0:
            raise ExchangeTimeout("истекло время ожидания блокировки файла")
        try:
            fcntl.flock(deskr, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except OSError as oshibka:
            if oshibka.errno not in (errno.EACCES, errno.EAGAIN):
                raise
        time.sleep(min(interval, ostatok))
    try:
        yield
    finally:
        fcntl.flock(deskr, fcntl.LOCK_UN)


def read_lines(deskr: int) -> list[bytes]:
    razmer = os.fstat(deskr).st_size
    if razmer > MAKS_BAIT:
        raise ExchangeError("размер общего файла превышает 64 КиБ")

    dannye = bytearray()
    while len(dannye) < razmer:
        kusok = os.pread(deskr, min(65536, razmer - len(dannye)), len(dannye))
        if not kusok:
            raise ExchangeError("размер файла изменился во время чтения")
        dannye.extend(kusok)

    if not dannye:
        return []
    if not dannye.endswith(b"\n"):
        raise ExchangeError("последняя строка общего файла не заканчивается LF")
    return bytes(dannye[:-1]).split(b"\n")


def write_at(deskr: int, dannye: bytes, smeshenie: int) -> None:
    ostatok = memoryview(dannye)
    while ostatok:
        zapisano = os.pwrite(deskr, ostatok, smeshenie)
        if zapisano == 0:
            raise ExchangeError("не удалось продолжить запись в общий файл")
        smeshenie += zapisano
        ostatok = ostatok[zapisano:]


@contextmanager
def finish_write() -> Iterator[None]:
    maska = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT})
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, maska)


def enqueue(
    deskr: int, id_zaprosov: list[str], srok: float, interval: float, komanda: str = "ping"
) -> float:
    id_v_baitah = {id_zaprosa.encode("ascii") for id_zaprosa in id_zaprosov}
    paket = "".join(f"REQUEST {i} {komanda}\n" for i in id_zaprosov).encode("ascii")
    while time.monotonic() < srok:
        with file_lock(deskr, srok, interval):
            stroki = read_lines(deskr)
            for stroka in stroki:
                polya = stroka.split()
                if len(polya) >= 2 and polya[1] in id_v_baitah:
                    raise IdInUse(
                        f"ID {polya[1].decode('ascii')} уже используется в файле"
                    )

            smeshenie = os.fstat(deskr).st_size
            if len(stroki) + len(id_zaprosov) <= LIMIT_OCHEREDI and smeshenie + len(paket) <= MAKS_BAIT:
                with finish_write():
                    write_at(deskr, paket, smeshenie)
                return time.monotonic()
        pause_until(srok, interval)
    raise ExchangeTimeout("очередь заполнена: истекло время ожидания свободного места")


def consume_responses(
    deskr: int, zhdem: set[bytes], srok: float, interval: float
) -> list[tuple[bytes, bytes, bytes]]:
    otvety = []
    with file_lock(deskr, srok, interval):
        ostavit = []
        prochitano = set()
        for stroka in read_lines(deskr):
            polya = stroka.split(b" ")
            if len(polya) == 3:
                sost, id_zaprosa, znach = polya
                gotov = (sost == b"RESPONSE" and znach == b"pong") or (
                    sost == b"ERROR" and znach in (b"BAD_REQUEST", b"SERVER_RESTARTED")
                )
                if gotov and id_zaprosa in zhdem and id_zaprosa not in prochitano:
                    prochitano.add(id_zaprosa)
                    otvety.append((sost, id_zaprosa, znach))
                    continue
            ostavit.append(stroka)

        if otvety:
            dannye = b"".join(stroka + b"\n" for stroka in ostavit)
            with finish_write():
                write_at(deskr, dannye, 0)
                os.ftruncate(deskr, len(dannye))
    return otvety


def pause_until(srok: float, interval: float) -> None:
    ostatok = srok - time.monotonic()
    if ostatok > 0:
        time.sleep(min(interval, ostatok))


def exchange(
    deskr: int, id_zaprosov: list[str], taimaut: float, interval: float, komanda: str = "ping"
) -> int:
    vremya_otpravki = enqueue(deskr, id_zaprosov, time.monotonic() + taimaut, interval, komanda)
    zhdem = {id_zaprosa.encode("ascii") for id_zaprosa in id_zaprosov}
    srok = vremya_otpravki + taimaut
    itog = 0

    for id_zaprosa in id_zaprosov:
        print(f"→ REQUEST {id_zaprosa} {komanda}", flush=True)

    while zhdem:
        if time.monotonic() >= srok:
            bez_otveta = ", ".join(i.decode("ascii") for i in sorted(zhdem))
            raise ExchangeError(f"тайм-аут ответа для ID {bez_otveta}")

        for sost, id_zaprosa, znach in consume_responses(deskr, zhdem, srok, interval):
            zhdem.remove(id_zaprosa)
            otvet = b" ".join((sost, id_zaprosa, znach)).decode("ascii")
            if sost == b"ERROR":
                print(f"← {otvet}", file=sys.stderr, flush=True)
            else:
                itog += 1
                proshlo_ms = (time.monotonic() - vremya_otpravki) * 1000
                print(f"← {otvet} ({proshlo_ms:.1f} мс)", flush=True)

        if zhdem:
            pause_until(srok, interval)
    return itog


def run_lan(
    host: str, port: int, id_zaprosov: list[str], taimaut: float, komanda: str = "ping"
) -> int:
    itog = 0
    try:
        for id_zaprosa in id_zaprosov:
            nachalo = time.monotonic()
            print(f"→ REQUEST {id_zaprosa} {komanda}", flush=True)
            sost, znach = fetch_reply(host, port, id_zaprosa, taimaut, komanda)
            if sost == "ERROR":
                print(f"← ERROR {id_zaprosa} {znach}", file=sys.stderr, flush=True)
            else:
                itog += 1
                proshlo_ms = (time.monotonic() - nachalo) * 1000
                print(f"← RESPONSE {id_zaprosa} pong ({proshlo_ms:.1f} мс)", flush=True)
    except KeyboardInterrupt:
        print("\nОбмен прерван.", file=sys.stderr)
        return 130
    except (OSError, ValueError) as oshibka:
        print(f"Ошибка ({host}:{port}, ID {id_zaprosa}): {oshibka}", file=sys.stderr)
        return 1

    print(f"Получено pong: {itog}/{len(id_zaprosov)}")
    return 0 if itog == len(id_zaprosov) else 1


def positive_int(znach: str) -> int:
    try:
        chislo = int(znach)
    except ValueError as oshibka:
        raise argparse.ArgumentTypeError("ожидается целое число") from oshibka
    if not 1 <= chislo <= 2_147_483_647:
        raise argparse.ArgumentTypeError("ожидается число от 1 до 2147483647")
    return chislo


def main() -> int:
    razbor = argparse.ArgumentParser(description="Клиент ping/pong через общий файл.")
    razbor.add_argument("ids", nargs="*", metavar="ID", help="явные ID запросов, например a1 b2")
    razbor.add_argument("--count", type=positive_int, help="число запросов со случайными ID (по умолчанию 2)")
    razbor.add_argument("--host", help="IP или имя Linux-сервера в локальной сети")
    razbor.add_argument("--port", type=positive_int, default=8765, help="TCP-порт сервера")
    razbor.add_argument("--file", default="channel.txt", help="путь к общему файлу")
    razbor.add_argument("--command", default="ping", help="команда запроса (по умолчанию ping)")
    razbor.add_argument("--timeout-ms", type=positive_int, default=5000,
                        help="лимит ожидания публикации, затем ответа (по 5000 мс)")
    razbor.add_argument("--poll-ms", type=positive_int, default=50,
                        help="интервал проверки файла (50 мс)")
    param = razbor.parse_args()
    if param.port > 65535:
        razbor.error("порт должен быть в диапазоне от 1 до 65535")
    if not command_re.fullmatch(param.command):
        razbor.error("команда должна содержать 1–32 символа A–Z, a–z, 0–9, _ или -")

    if param.ids and param.count is not None:
        razbor.error("укажите явные ID либо --count")
    podcht = len(param.ids) if param.ids else (param.count or 2)
    if podcht > 10_000:
        razbor.error("за один запуск допускается до 10000 запросов")
    id_zaprosov = param.ids or [str(uuid4()) for _ in range(podcht)]
    for id_zaprosa in id_zaprosov:
        if not id_re.fullmatch(id_zaprosa):
            razbor.error(f"недопустимый ID {id_zaprosa!r}: используйте 1–64 символа A–Z, a–z, 0–9, _ или -")
    if len(set(id_zaprosov)) != len(id_zaprosov):
        razbor.error("ID запросов должны быть уникальными в пределах одного запуска")

    if param.host:
        return run_lan(param.host, param.port, id_zaprosov, param.timeout_ms / 1000, param.command)
    if os.name != "posix":
        razbor.error("для сетевого режима укажите --host IP_СЕРВЕРА")

    try:
        deskr = os.open(param.file, os.O_RDWR | os.O_CREAT | os.O_NONBLOCK, 0o600)
        try:
            if not stat.S_ISREG(os.fstat(deskr).st_mode):
                raise ExchangeError("для обмена нужен обычный файл")
            itog = 0
            for nachalo in range(0, podcht, RAZMER_PAKETA):
                itog += exchange(
                    deskr, id_zaprosov[nachalo:nachalo + RAZMER_PAKETA],
                    param.timeout_ms / 1000, param.poll_ms / 1000, param.command,
                )
        finally:
            os.close(deskr)
    except KeyboardInterrupt:
        print("\nОбмен прерван.", file=sys.stderr)
        return 130
    except (OSError, ExchangeError) as oshibka:
        print(f"Ошибка ({param.file}): {oshibka}", file=sys.stderr)
        return 1

    print(f"Получено pong: {itog}/{podcht}")
    return 0 if itog == podcht else 1


if __name__ == "__main__":
    sys.exit(main())
