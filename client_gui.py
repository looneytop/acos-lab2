"""A small desktop interface for the file-based ping/pong client."""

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
    def __init__(self, okno: tk.Tk, fayl: str) -> None:
        self.okno = okno
        self.protsess = None
        self.sobytiya = Queue()
        self.zakryvaem = False
        self.ostanavlivaem = False

        okno.title("Ping / Pong")
        okno.geometry("650x465")
        okno.minsize(540, 375)
        okno.protocol("WM_DELETE_WINDOW", self.close)

        self.fayl = tk.StringVar(value=fayl)
        self.podcht = tk.StringVar(value="2")
        self.id_zaprosov = tk.StringVar()
        self.sost = tk.StringVar(value="Готов к запуску")

        panelka = ttk.Frame(okno, padding=20)
        panelka.pack(fill="both", expand=True)
        panelka.columnconfigure(1, weight=1)
        panelka.rowconfigure(5, weight=1)

        ttk.Label(panelka, text="Ping / Pong", font=("TkDefaultFont", 20, "bold")).grid(
            row=0, column=0, columnspan=3, sticky="w", pady=(0, 15)
        )
        ttk.Label(panelka, text="Файл обмена").grid(row=1, column=0, sticky="w", padx=(0, 12))
        self.pole_fayla = ttk.Entry(panelka, textvariable=self.fayl)
        self.pole_fayla.grid(row=1, column=1, sticky="ew")
        self.knopka_obzor = ttk.Button(panelka, text="Обзор…", command=self.choose_file)
        self.knopka_obzor.grid(row=1, column=2, padx=(8, 0))

        ttk.Label(panelka, text="Запросов").grid(row=2, column=0, sticky="w", pady=(8, 0))
        self.pole_kolva = ttk.Entry(panelka, textvariable=self.podcht, width=8)
        self.pole_kolva.grid(row=2, column=1, sticky="w", pady=(8, 0))
        ttk.Label(panelka, text="ID вручную").grid(row=3, column=0, sticky="w", pady=(8, 0))
        self.pole_id = ttk.Entry(panelka, textvariable=self.id_zaprosov)
        self.pole_id.grid(row=3, column=1, columnspan=2, sticky="ew", pady=(8, 0))
        ttk.Label(panelka, text="Через пробел, например a1 b2. Пусто = случайные ID.").grid(
            row=4, column=1, columnspan=2, sticky="w", pady=(3, 10)
        )
        self.id_zaprosov.trace_add("write", self.refresh_controls)

        self.zhurnal = ScrolledText(
            panelka, wrap="word", height=10, font="TkFixedFont",
            background="#f5f7fa", foreground="#17263a", padx=10, pady=8,
            relief="flat", highlightthickness=1, highlightbackground="#d6dde5",
            highlightcolor="#808fa3", state="disabled",
        )
        self.zhurnal.grid(row=5, column=0, columnspan=3, sticky="nsew")
        self.zhurnal.tag_configure("request", foreground="#365581")
        self.zhurnal.tag_configure("response", foreground="#176946")
        self.zhurnal.tag_configure("error", foreground="#aa3036")

        nizhnyaya_panel = ttk.Frame(panelka)
        nizhnyaya_panel.grid(row=6, column=0, columnspan=3, sticky="ew", pady=(12, 0))
        ttk.Label(nizhnyaya_panel, textvariable=self.sost).pack(side="left")
        self.knopka_stop = ttk.Button(nizhnyaya_panel, text="Остановить", command=self.stop)
        self.knopka_stop.pack(side="right")
        self.knopka_start = ttk.Button(nizhnyaya_panel, text="Запустить", command=self.start)
        self.knopka_start.pack(side="right", padx=(0, 8))
        self.refresh_controls()
        okno.after(40, self.drain_events)

    def choose_file(self) -> None:
        put = filedialog.askopenfilename(parent=self.okno, title="Выберите общий файл сервера")
        if put:
            self.fayl.set(put)

    def refresh_controls(self, *_args) -> None:
        zanyat = self.protsess is not None
        for element in (self.pole_fayla, self.knopka_obzor, self.pole_id, self.knopka_start):
            element.configure(state="disabled" if zanyat else "normal")
        self.pole_kolva.configure(state="disabled" if zanyat or self.id_zaprosov.get().strip() else "normal")
        self.knopka_stop.configure(state="normal" if zanyat and not self.ostanavlivaem else "disabled")

    def start(self) -> None:
        if self.protsess is not None:
            return

        put = self.fayl.get().strip()
        if not put:
            self.sost.set("Укажите общий файл")
            return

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

        self.zhurnal.configure(state="normal")
        self.zhurnal.delete("1.0", "end")
        self.zhurnal.configure(state="disabled")

        try:
            protsess = subprocess.Popen(
                [sys.executable, "-u", str(PUT_KLIENTA), "--file", put, *komanda],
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
                elif znach in (130, -signal.SIGINT):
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
    param = razbor.parse_args()
    if sys.platform == "darwin" and tk.TkVersion < 8.6:
        razbor.exit(1, "На macOS запустите окно через Python с Tk 8.6 или новее.\n")
    okno = tk.Tk()
    ClientWindow(okno, param.file)
    okno.mainloop()


if __name__ == "__main__":
    main()
