import re
import socket
import time

ID_RE = re.compile(rb"[A-Za-z0-9_-]{1,64}")
ERROR_RE = re.compile(rb"[A-Z_]{1,32}")
MAX_STROKA = 128


def read_line(sock: socket.socket, srok: float) -> bytes:
    dannye = bytearray()
    while len(dannye) < MAX_STROKA:
        ostatok = srok - time.monotonic()
        if ostatok <= 0:
            raise TimeoutError("истекло время ожидания сообщения")
        sock.settimeout(ostatok)
        kusok = sock.recv(MAX_STROKA - len(dannye))
        if not kusok:
            raise ValueError("соединение закрыто до конца строки")
        stroka, lf, _ = kusok.partition(b"\n")
        dannye.extend(stroka)
        if lf:
            return bytes(dannye)
    raise ValueError("слишком длинная строка")


def fetch_reply(
    host: str, port: int, id_zaprosa: str, taimaut: float, komanda: str = "ping"
) -> tuple[str, str]:
    srok = time.monotonic() + taimaut
    kod_id = id_zaprosa.encode("ascii")
    with socket.create_connection((host, port), timeout=taimaut) as sock:
        ostatok = srok - time.monotonic()
        if ostatok <= 0:
            raise TimeoutError("истекло время подключения")
        sock.settimeout(ostatok)
        sock.sendall(b"REQUEST " + kod_id + b" " + komanda.encode("ascii") + b"\n")
        otvet = read_line(sock, srok)

    polya = otvet.split(b" ")
    if len(polya) == 3:
        sost, id_otveta, znach = polya
        if sost == b"RESPONSE" and id_otveta == kod_id and znach == b"pong":
            return "RESPONSE", "pong"
        if sost == b"ERROR" and ERROR_RE.fullmatch(znach):
            if id_otveta == kod_id or (id_otveta == b"-" and znach == b"BUSY"):
                return "ERROR", znach.decode("ascii")
    raise ValueError("сервер вернул ответ неверного формата или с чужим ID")
