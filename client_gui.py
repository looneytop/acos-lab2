"""Окно для запуска клиента и просмотра ответов."""

import argparse
from pathlib import Path
from queue import Empty, Queue
import signal
import subprocess
import sys
from threading import Thread

try:
    import tkinter as tk
    from tkinter import filedialog, ttk
    from tkinter.scrolledtext import ScrolledText
except ImportError:
    sys.exit("Для окна нужен Python с Tkinter. Консольный клиент: python3 client.py")

PUT_KLIENTA = Path(__file__).with_name("client.py").resolve()


class ClientWindow:
    def __init__(
        self, okno: tk.Tk, fayl: str, server_ip: str = "", port: int = 8765
    ) -> None:
        self.okno = okno
        self.protsess = None
        self.sobytiya = Queue()
        self.zakryvaem = False
        self.ostanavlivaem = False

        okno.title("Ping / Pong")
        okno.geometry("650x535")
        okno.minsize(540, 410)
        okno.protocol("WM_DELETE_WINDOW", self.close)

        self.fayl = tk.StringVar(value=fayl)
        self.server_ip = tk.StringVar(value=server_ip)
        self.port = tk.StringVar(value=str(port))
        self.podcht = tk.StringVar(value="2")
        self.id_zaprosov = tk.StringVar()
        self.komanda = tk.StringVar(value="ping")
        self.sost = tk.StringVar(value="Готов к запуску")

        panelka = ttk.Frame(okno, padding=20)
        panelka.pack(fill="both", expand=True)
        panelka.columnconfigure(1, weight=1)
        panelka.rowconfigure(7, weight=1)

        ttk.Label(panelka, text="Ping / Pong", font=("TkDefaultFont", 20, "bold")).grid(
            row=0, column=0, columnspan=3, sticky="w", pady=(0, 15)
        )
        ttk.Label(panelka, text="IP сервера").grid(row=1, column=0, sticky="w", padx=(0, 12))
        self.pole_ip = ttk.Entry(panelka, textvariable=self.server_ip)
        self.pole_ip.grid(row=1, column=1, sticky="ew", pady=(0, 8))
        port_panel = ttk.Frame(panelka)
        port_panel.grid(row=1, column=2, padx=(8, 0), pady=(0, 8))
        ttk.Label(port_panel, text="Порт").pack(side="left", padx=(0, 5))
        self.pole_porta = ttk.Entry(port_panel, textvariable=self.port, width=7)
        self.pole_porta.pack(side="left")
        ttk.Label(panelka, text="Локальный файл").grid(row=2, column=0, sticky="w", padx=(0, 12))
        self.pole_fayla = ttk.Entry(panelka, textvariable=self.fayl)
        self.pole_fayla.grid(row=2, column=1, sticky="ew")
        self.knopka_obzor = ttk.Button(panelka, text="Обзор…", command=self.choose_file)
        self.knopka_obzor.grid(row=2, column=2, padx=(8, 0))

        ttk.Label(panelka, text="Запросов").grid(row=3, column=0, sticky="w", pady=(8, 0))
        self.pole_kolva = ttk.Entry(panelka, textvariable=self.podcht, width=8)
        self.pole_kolva.grid(row=3, column=1, sticky="w", pady=(8, 0))
        ttk.Label(panelka, text="ID вручную").grid(row=4, column=0, sticky="w", pady=(8, 0))
        self.pole_id = ttk.Entry(panelka, textvariable=self.id_zaprosov)
        self.pole_id.grid(row=4, column=1, columnspan=2, sticky="ew", pady=(8, 0))
        ttk.Label(panelka, text="Через пробел, например a1 b2. Пусто = случайные ID.").grid(
            row=5, column=1, columnspan=2, sticky="w", pady=(3, 10)
        )

        ttk.Label(panelka, text="Команда").grid(row=6, column=0, sticky="w", pady=(0, 10))
        self.pole_komandy = ttk.Entry(panelka, textvariable=self.komanda)
        self.pole_komandy.grid(row=6, column=1, columnspan=2, sticky="ew", pady=(0, 10))

        self.zhurnal = ScrolledText(
            panelka, wrap="word", height=10, font="TkFixedFont",
            background="#f5f7fa", foreground="#17263a", padx=10, pady=8,
            relief="flat", highlightthickness=1, highlightbackground="#d6dde5",
            highlightcolor="#808fa3", state="disabled",
        )
        self.zhurnal.grid(row=7, column=0, columnspan=3, sticky="nsew")
        self.zhurnal.tag_configure("request", foreground="#365581")
        self.zhurnal.tag_configure("response", foreground="#176946")
        self.zhurnal.tag_configure("error", foreground="#aa3036")

        nizhnyaya_panel = ttk.Frame(panelka)
        nizhnyaya_panel.grid(row=8, column=0, columnspan=3, sticky="ew", pady=(12, 0))
        ttk.Label(nizhnyaya_panel, textvariable=self.sost).pack(side="left")
        self.knopka_stop = ttk.Button(nizhnyaya_panel, text="Остановить", command=self.stop)
        self.knopka_stop.pack(side="right")
        self.knopka_start = ttk.Button(nizhnyaya_panel, text="Запустить", command=self.start)
        self.knopka_start.pack(side="right", padx=(0, 8))
        self.id_zaprosov.trace_add("write", self.refresh_controls)
        self.server_ip.trace_add("write", self.refresh_controls)
        self.refresh_controls()
        okno.after(40, self.drain_events)

    def choose_file(self) -> None:
        put = filedialog.askopenfilename(parent=self.okno, title="Выберите общий файл сервера")
        if put:
            self.fayl.set(put)

    def refresh_controls(self, *_args) -> None:
        zanyat = self.protsess is not None
        setevoy = bool(self.server_ip.get().strip())
        for element in (self.pole_ip, self.pole_id, self.pole_komandy, self.knopka_start):
            element.configure(state="disabled" if zanyat else "normal")
        for element in (self.pole_fayla, self.knopka_obzor):
            element.configure(state="disabled" if zanyat or setevoy else "normal")
        self.pole_porta.configure(state="normal" if setevoy and not zanyat else "disabled")
        self.pole_kolva.configure(state="disabled" if zanyat or self.id_zaprosov.get().strip() else "normal")
        self.knopka_stop.configure(state="normal" if zanyat and not self.ostanavlivaem else "disabled")

    def start(self) -> None:
        if self.protsess is not None:
            return

        komanda_zaprosa = self.komanda.get().strip()
        if not komanda_zaprosa:
            self.sost.set("Введите команду")
            return

        adres = self.server_ip.get().strip()
        if adres:
            try:
                port = int(self.port.get())
                if not 1 <= port <= 65535:
                    raise ValueError
            except ValueError:
                self.sost.set("Укажите порт от 1 до 65535")
                return
            rezhim = ["--host", adres, "--port", str(port)]
        else:
            put = self.fayl.get().strip()
            if sys.platform == "win32" or not put:
                self.sost.set("Укажите IP сервера" if sys.platform == "win32" else "Укажите общий файл")
                return
            rezhim = ["--file", put]

        id_zaprosov = self.id_zaprosov.get().split()
        if id_zaprosov:
            komanda = ["--", *id_zaprosov]
        else:
            try:
                podcht = int(self.podcht.get())
                if not 1 <= podcht <= 10_000:
                    raise ValueError
            except ValueError:
                self.sost.set("Введите число запросов от 1 до 10 000")
                return
            komanda = ["--count", str(podcht)]

        try:
            protsess = subprocess.Popen(
                [sys.executable, "-X", "utf8", "-u", str(PUT_KLIENTA), *rezhim,
                 f"--command={komanda_zaprosa}", *komanda],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                encoding="utf-8",
                errors="replace",
            )
        except OSError as oshibka:
            self.append_log(f"Ошибка запуска: {oshibka}\n")
            self.sost.set("Ошибка запуска")
            return

        self.protsess = protsess
        self.ostanavlivaem = False
        self.sost.set("Обмен выполняется…")
        self.refresh_controls()
        Thread(target=self.read_output, args=(protsess,), daemon=True).start()

    def read_output(self, protsess: subprocess.Popen) -> None:
        with protsess.stdout as vyvod:
            for stroka in vyvod:
                self.sobytiya.put(("line", stroka))
        self.sobytiya.put(("exit", protsess.wait()))

    def append_log(self, stroka: str) -> None:
        metka = ""
        if stroka.startswith("→ REQUEST"):
            metka = "request"
        elif stroka.startswith("← RESPONSE"):
            metka = "response"
        elif stroka.startswith(("Ошибка", "← ERROR")):
            metka = "error"
        self.zhurnal.configure(state="normal")
        self.zhurnal.insert("end", stroka, metka)
        self.zhurnal.see("end")
        self.zhurnal.configure(state="disabled")

    def drain_events(self) -> None:
        for _ in range(120):
            try:
                tip, znach = self.sobytiya.get_nowait()
            except Empty:
                break
            if tip == "line":
                self.append_log(znach)
            else:
                self.protsess = None
                if self.zakryvaem:
                    self.okno.destroy()
                    return
                if znach == 0:
                    self.sost.set("Обмен завершён")
                elif self.ostanavlivaem or znach in (130, -signal.SIGINT):
                    self.sost.set("Обмен остановлен")
                else:
                    self.sost.set("Ошибка обмена · см. журнал")
                self.ostanavlivaem = False
                self.refresh_controls()
        self.okno.after(40, self.drain_events)

    def stop(self) -> None:
        if self.protsess is not None and not self.ostanavlivaem:
            self.ostanavlivaem = True
            self.sost.set("Остановка…")
            self.refresh_controls()
            if sys.platform == "win32":
                self.protsess.terminate()
            else:
                self.protsess.send_signal(signal.SIGINT)

    def close(self) -> None:
        if self.protsess is None:
            self.okno.destroy()
        else:
            self.zakryvaem = True
            self.stop()


def main() -> None:
    razbor = argparse.ArgumentParser(description="Графический клиент Ping / Pong.")
    razbor.add_argument("--file", default="channel.txt", help="путь к общему файлу")
    razbor.add_argument("--host", default="", help="IP или имя Linux-сервера")
    razbor.add_argument("--port", type=int, default=8765, help="TCP-порт сервера")
    param = razbor.parse_args()
    if not 1 <= param.port <= 65535:
        razbor.error("порт должен быть в диапазоне от 1 до 65535")
    if sys.platform == "darwin" and tk.TkVersion < 8.6:
        razbor.exit(1, "На macOS запустите окно через Python с Tk 8.6 или новее.\n")
    okno = tk.Tk()
    ClientWindow(okno, param.file, param.host, param.port)
    okno.mainloop()


if __name__ == "__main__":
    main()
