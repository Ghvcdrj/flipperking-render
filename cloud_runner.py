#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
cloud_runner.py — обёртка для запуска FlipperKing (Binance Demo Futures, BTCUSDC)
на бесплатном облачном хостинге (Render / Koyeb / Northflank / любой Docker/PaaS).

Что делает:
  1. Поднимает минимальный HTTP-сервер на порту $PORT (по умолчанию 10000):
       GET /health  — 200, если всё в порядке (или торговля выключена); 503, если бот
                      должен работать, но не работает / heartbeat устарел.
       GET /status  — JSON: режим, состояние бота, heartbeat, доступность Binance,
                      краткое состояние пачки (без ключей).
       GET /logs    — последние строки лога бота (без ключей), до 200 строк.
       GET /        — то же, что /health.
  2. Если BOT_ENABLED=1 — запускает flipper_king_testnet_maker.py как дочерний процесс
     и следит за ним как локальный watchdog: перезапуск при падении или если
     heartbeat не обновлялся > 60 с. Коды 3/4/5 (нет ключей / ключи отклонены /
     Hedge Mode) — перезапуск не выполняется.
     Если BOT_ENABLED не равен 1 — работает ТОЛЬКО health-сервер, бот не стартует
     (режим проверки хостинга и гео-доступа без торговли).
  3. Раз в 5 минут проверяет публичный /fapi/v1/time на demo-fapi и fapi
     (виден ли Binance с IP хостинга, нет ли HTTP 451).

Ключи берутся только из переменных окружения BINANCE_TESTNET_API_KEY /
BINANCE_TESTNET_API_SECRET (или BINANCE_DEMO_API_KEY / BINANCE_DEMO_API_SECRET).
Значения ключей нигде не печатаются.

Переменные окружения:
  PORT                 порт HTTP (Render/Koyeb задают сами)
  BOT_ENABLED          1 = запускать торгового бота; иначе только health (по умолчанию 0)
  BOT_ARGS             аргументы бота (по умолчанию как на боксе)
  LOG_DIR              каталог логов/состояния (по умолчанию ./logs рядом с этим файлом)
  HEARTBEAT_STALE_SEC  порог устаревания heartbeat (по умолчанию 60)
  BINANCE_PROBE_SEC    период проверки доступности Binance (по умолчанию 300)
Только стандартная библиотека Python 3.9+.
"""
from __future__ import annotations

import json
import os
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Deque, Dict, List, Optional

HERE = os.path.dirname(os.path.abspath(__file__))
BOT = os.path.join(HERE, "flipper_king_testnet_maker.py")
TZ5 = timezone(timedelta(hours=5))
VERSION = "cloud_runner 1.0"

DEFAULT_ARGS = ("--symbol BTCUSDC --lot 0.01 --step 2.0 --reversal-pullback 1.5 "
                "--emergency-stop 3.0 --max-positions 3 --deposit 100 --leverage 20 "
                "--gate-fee stress")
NO_RESTART_CODES = {3, 4, 5}
PROBES = {
    "demo_fapi": "https://demo-fapi.binance.com/fapi/v1/time",
    "testnet_fapi": "https://testnet.binancefuture.com/fapi/v1/time",
    "live_fapi": "https://fapi.binance.com/fapi/v1/time",
}


def now_str() -> str:
    return datetime.now(TZ5).strftime("%Y-%m-%d %H:%M:%S")


def log(msg: str) -> None:
    print("%s [cloud_runner] %s" % (now_str(), msg), flush=True)


def env_flag(name: str, default: str = "0") -> bool:
    return os.environ.get(name, default).strip().lower() in ("1", "true", "yes", "on", "да")


class Supervisor:
    def __init__(self) -> None:
        self.enabled = env_flag("BOT_ENABLED", "0")
        self.log_dir = os.environ.get("LOG_DIR", os.path.join(HERE, "logs"))
        self.hb_path = os.path.join(self.log_dir, "heartbeat")
        self.stale = float(os.environ.get("HEARTBEAT_STALE_SEC", "60"))
        self.args = shlex.split(os.environ.get("BOT_ARGS", DEFAULT_ARGS))
        self.proc: Optional[subprocess.Popen] = None
        self.started_at = time.time()
        self.bot_started_at: Optional[float] = None
        self.restarts = 0
        self.last_exit: Optional[int] = None
        self.fatal: Optional[str] = None
        self.events: Deque[str] = deque(maxlen=50)
        self.tail: Deque[str] = deque(maxlen=400)
        self.probe: Dict[str, dict] = {}
        self.lock = threading.Lock()
        self.stop_evt = threading.Event()
        os.makedirs(self.log_dir, exist_ok=True)

    # ---------- события ----------
    def event(self, msg: str) -> None:
        line = "%s %s" % (now_str(), msg)
        self.events.append(line)
        log(msg)

    # ---------- бот ----------
    def keys_present(self) -> bool:
        k = os.environ.get("BINANCE_TESTNET_API_KEY") or os.environ.get("BINANCE_DEMO_API_KEY")
        s = os.environ.get("BINANCE_TESTNET_API_SECRET") or os.environ.get("BINANCE_DEMO_API_SECRET")
        return bool(k and s)

    def start_bot(self) -> None:
        env = dict(os.environ)
        # бот сам читает .env.testnet/.env рядом с собой, если они есть; ключи из окружения имеют приоритет
        try:
            os.remove(self.hb_path)
        except OSError:
            pass
        cmd = [sys.executable, "-u", BOT, "--log-dir", self.log_dir] + self.args
        self.proc = subprocess.Popen(cmd, cwd=HERE, env=env, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.bot_started_at = time.time()
        threading.Thread(target=self._pump, args=(self.proc,), daemon=True).start()
        self.event("бот запущен, PID=%d" % self.proc.pid)

    def _pump(self, proc: subprocess.Popen) -> None:
        log_path = os.path.join(self.log_dir, "cloud_bot_stdout.log")
        try:
            with open(log_path, "a", encoding="utf-8") as f:
                assert proc.stdout is not None
                for line in proc.stdout:
                    line = line.rstrip("\n")
                    self.tail.append(line)
                    f.write(line + "\n")
                    f.flush()
                    print(line, flush=True)  # в логи хостинга
        except Exception as e:  # noqa: BLE001
            log("чтение вывода бота: %s" % e)

    def stop_bot(self, why: str) -> None:
        p = self.proc
        if p is None or p.poll() is not None:
            return
        self.event("остановка бота (%s), PID=%d" % (why, p.pid))
        try:
            p.send_signal(signal.SIGTERM)
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        except Exception as e:  # noqa: BLE001
            log("ошибка остановки: %s" % e)

    def heartbeat_age(self) -> Optional[float]:
        try:
            return time.time() - os.path.getmtime(self.hb_path)
        except OSError:
            return None

    def supervise_loop(self) -> None:
        if not self.enabled:
            self.event("BOT_ENABLED != 1: режим только health-check, торговый бот НЕ запускается")
            return
        if not self.keys_present():
            self.fatal = "нет ключей BINANCE_TESTNET_API_KEY / BINANCE_TESTNET_API_SECRET в переменных окружения"
            self.event(self.fatal)
            return
        self.start_bot()
        while not self.stop_evt.wait(10):
            p = self.proc
            if p is None:
                continue
            rc = p.poll()
            if rc is not None:
                self.last_exit = rc
                if rc in NO_RESTART_CODES:
                    self.fatal = "бот завершился с кодом %d (нет ключей / ключи отклонены / Hedge Mode), перезапуск не выполняется" % rc
                    self.event(self.fatal)
                    return
                self.restarts += 1
                self.event("процесс бота завершился (код %s), перезапуск #%d" % (rc, self.restarts))
                time.sleep(min(60, 5 * self.restarts) if rc != 0 else 3)
                if self.stop_evt.is_set():
                    return
                self.start_bot()
                continue
            age = self.heartbeat_age()
            since_start = time.time() - (self.bot_started_at or time.time())
            # на старте бот может долго повторять сетевые запросы; даём до 180 с
            limit = max(self.stale, 180.0) if age is None else self.stale
            if (age is None and since_start > limit) or (age is not None and age > self.stale and since_start > self.stale):
                self.restarts += 1
                self.event("heartbeat устарел (возраст %s с), перезапуск #%d" % (
                    "нет" if age is None else int(age), self.restarts))
                self.stop_bot("устаревший heartbeat")
                self.start_bot()

    # ---------- проверка Binance ----------
    def probe_once(self) -> None:
        res: Dict[str, dict] = {}
        for name, url in PROBES.items():
            t0 = time.time()
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "flipperking-cloud-runner"})
                with urllib.request.urlopen(req, timeout=10) as r:
                    body = r.read(200).decode("utf-8", "replace")
                    res[name] = {"http": r.status, "ok": r.status == 200 and "serverTime" in body,
                                 "ms": int((time.time() - t0) * 1000)}
            except urllib.error.HTTPError as e:
                res[name] = {"http": e.code, "ok": False, "ms": int((time.time() - t0) * 1000),
                             "note": "451 = регион заблокирован Binance" if e.code == 451 else ""}
            except Exception as e:  # noqa: BLE001
                res[name] = {"http": None, "ok": False, "error": type(e).__name__ + ": " + str(e)[:120]}
        res["checked_at"] = {"utc5": now_str()}
        self.probe = res

    def probe_loop(self) -> None:
        period = float(os.environ.get("BINANCE_PROBE_SEC", "300"))
        while True:
            self.probe_once()
            if self.stop_evt.wait(period):
                return

    # ---------- статус ----------
    def bot_state(self) -> dict:
        path = os.path.join(self.log_dir, "flipperking_testnet_state.json")
        try:
            with open(path, "r", encoding="utf-8") as f:
                s = json.load(f)
        except Exception:  # noqa: BLE001
            return {}
        b = s.get("basket") or {}
        return {
            "updated": s.get("updated"),
            "bid": s.get("bid"), "ask": s.get("ask"),
            "basket_side": b.get("side"),
            "basket_positions": b.get("count"),
            "floating": s.get("floating"),
            "realized_actual": s.get("realized_actual"),
            "realized_stress": s.get("realized_stress"),
            "virtual_balance_actual": s.get("virtual_balance_actual"),
            "consec_losses": s.get("consec_losses"),
        }

    def status(self) -> dict:
        p = self.proc
        running = bool(p is not None and p.poll() is None)
        age = self.heartbeat_age()
        if not self.enabled:
            state = "health_only"
            healthy = True
        elif self.fatal:
            state = "fatal"
            healthy = False
        elif running and age is not None and age <= max(self.stale, 180.0):
            state = "running"
            healthy = True
        elif running and self.bot_started_at and time.time() - self.bot_started_at < 180:
            state = "starting"
            healthy = True
        else:
            state = "down"
            healthy = False
        return {
            "service": "FlipperKing cloud runner",
            "version": VERSION,
            "time_utc5": now_str(),
            "host": socket.gethostname(),
            "mode": "trading" if self.enabled else "health_only",
            "bot_state": state,
            "healthy": healthy,
            "bot_pid": p.pid if running and p is not None else None,
            "heartbeat_age_sec": None if age is None else round(age, 1),
            "restarts": self.restarts,
            "last_exit_code": self.last_exit,
            "fatal": self.fatal,
            "keys_present": self.keys_present(),
            "uptime_sec": int(time.time() - self.started_at),
            "binance": self.probe,
            "bot": self.bot_state(),
            "events": list(self.events)[-10:],
        }

    def shutdown(self) -> None:
        self.stop_evt.set()
        self.stop_bot("остановка сервиса")


SUP = Supervisor()


class Handler(BaseHTTPRequestHandler):
    server_version = "FlipperKingHealth/1.0"

    def log_message(self, fmt: str, *args) -> None:  # тише в логах
        return

    def _send(self, code: int, body: str, ctype: str = "application/json; charset=utf-8") -> None:
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def do_HEAD(self) -> None:  # noqa: N802
        self.do_GET()

    def do_GET(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0].rstrip("/") or "/"
        st = SUP.status()
        if path in ("/", "/health"):
            self._send(200 if st["healthy"] else 503,
                       json.dumps({"ok": st["healthy"], "mode": st["mode"], "bot_state": st["bot_state"],
                                   "time_utc5": st["time_utc5"]}, ensure_ascii=False))
        elif path == "/status":
            self._send(200, json.dumps(st, ensure_ascii=False, indent=2))
        elif path == "/logs":
            lines: List[str] = list(SUP.tail)[-200:]
            self._send(200, "\n".join(lines) + "\n", "text/plain; charset=utf-8")
        else:
            self._send(404, json.dumps({"error": "not found"}))


def main() -> int:
    port = int(os.environ.get("PORT", "10000"))
    threading.Thread(target=SUP.probe_loop, name="probe", daemon=True).start()
    threading.Thread(target=SUP.supervise_loop, name="supervisor", daemon=True).start()

    def _term(*_):
        log("получен сигнал остановки")
        SUP.shutdown()
        os._exit(0)

    signal.signal(signal.SIGTERM, _term)
    signal.signal(signal.SIGINT, _term)
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    srv.daemon_threads = True
    log("%s слушает порт %d, режим: %s" % (VERSION, port, "trading" if SUP.enabled else "health_only"))
    srv.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
