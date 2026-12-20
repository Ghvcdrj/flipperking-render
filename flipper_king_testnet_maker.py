#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
FlipperKing — Binance USDⓈ-M Futures TESTNET, BTCUSDC, мейкер-ордера Post-Only (GTX).

Правила:
  * Вход и добор пачки: LIMIT timeInForce=GTX по лучшей цене стакана
    (BUY -> bestBid, SELL -> bestAsk), лот 0.01 BTC, добор через шаг $2.00 по тренду.
  * Разворот: откат от экстремума пачки на --reversal-pullback ($1.50).
  * ЖЁСТКОЕ ПРАВИЛО: вся пачка закрывается на развороте ТОЛЬКО при чистом плюсе
    Net >= 0 (после комиссии выхода). Убыточная пачка целиком НЕ закрывается —
    удерживается, пока Net не станет >= 0 (тогда закрывается целиком мейкер-лимиткой).
  * Выход: LIMIT GTX reduceOnly по лучшей цене (закрыть BUY -> bestAsk, закрыть SELL -> bestBid),
    перестановка по лучшей цене до исполнения; перед постановкой/перестановкой проверяется Net >= 0.
  * Аварийный стоп: MARKET reduceOnly при плавающем Net пачки <= -$3.00 (единственный выход в минус).
  * Риск: пауза 1 час после 3 убыточных пачек подряд, дневной стоп -$5.00,
    лимит новых пачек в час, максимум 3 позиции в пачке (депозит $100, плечо 20x).
  * Статистика: logs/daily_stats.json + logs/daily_stats.csv по датам UTC+5,
    Net фактический (0% Maker / 0.04% Taker BTCUSDC) и стресс-тест (0.02% Maker).
  * Только тестнет: подписанные запросы идут лишь на testnet.binancefuture.com /
    demo-fapi.binance.com. Ключи читаются из переменных окружения или .env и нигде не печатаются.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import hmac
import json
import logging
import math
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

VERSION = "2.0-testnet-maker"
TZ5 = timezone(timedelta(hours=5))
ALLOWED_BASES = ("https://testnet.binancefuture.com", "https://demo-fapi.binance.com")
HERE = os.path.dirname(os.path.abspath(__file__))
log = logging.getLogger("flipperking")

MAKER_FEE_ACTUAL = 0.0        # BTCUSDC perpetual: Maker 0%
TAKER_FEE_ACTUAL = 0.0004     # BTCUSDC perpetual: Taker 0.04%
MAKER_FEE_STRESS = 0.0002     # консервативная модель: 0.02% Maker


def now_ts() -> float:
    return time.time()


def fmt_ts(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else now_ts(), TZ5).strftime("%Y-%m-%d %H:%M:%S")


def day_key(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else now_ts(), TZ5).strftime("%Y-%m-%d")


def load_env_file(path: str) -> None:
    """Подхватывает KEY=VALUE из .env, не перезаписывая уже заданные переменные. Значения не логируются."""
    if not path or not os.path.isfile(path):
        return
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip().replace("export ", "")
                v = v.strip().strip('"').strip("'")
                if k and v and k not in os.environ:
                    os.environ[k] = v
    except OSError as e:
        log.warning("Не удалось прочитать %s: %s", path, e)


def atomic_write_json(path: str, data) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


# --------------------------------------------------------------------------- #
# REST-клиент тестнета
# --------------------------------------------------------------------------- #
class BinanceError(RuntimeError):
    def __init__(self, status: int, code: Optional[int], msg: str):
        super().__init__(f"HTTP {status} code={code}: {msg}")
        self.status = status
        self.code = code
        self.msg = msg


class TestnetClient:
    def __init__(self, api_key: str, api_secret: str, base_url: str, timeout: float = 8.0):
        base_url = base_url.rstrip("/")
        if base_url not in ALLOWED_BASES:
            raise ValueError("Разрешены только тестнет-эндпоинты Binance Futures: " + ", ".join(ALLOWED_BASES))
        self.base_url = base_url
        self.api_key = api_key
        self._secret = api_secret.encode()
        self.timeout = timeout
        self.time_offset_ms = 0

    def request(self, method: str, path: str, params: Optional[dict] = None, signed: bool = False):
        params = dict(params or {})
        headers = {"User-Agent": "flipper-king-testnet/" + VERSION}
        if signed:
            if not self.api_key or not self._secret:
                raise RuntimeError("Не заданы ключи Binance Futures Testnet")
            params["timestamp"] = int(time.time() * 1000) + self.time_offset_ms
            params.setdefault("recvWindow", 5000)
            query = urllib.parse.urlencode(params)
            sig = hmac.new(self._secret, query.encode(), hashlib.sha256).hexdigest()
            query += "&signature=" + sig
            headers["X-MBX-APIKEY"] = self.api_key
        else:
            query = urllib.parse.urlencode(params)
        url = self.base_url + path
        data = None
        if method in ("GET", "DELETE"):
            if query:
                url += "?" + query
        else:
            data = query.encode()
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        # GET/DELETE идемпотентны — кратковременные сетевые сбои повторяем; POST ордеров не повторяем.
        attempts = 3 if method in ("GET", "DELETE") else 1
        for attempt in range(attempts):
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    body = resp.read().decode()
                    return json.loads(body) if body else {}
            except urllib.error.HTTPError as he:
                body = he.read().decode(errors="replace")
                code, msg = None, body
                try:
                    j = json.loads(body)
                    code, msg = j.get("code"), j.get("msg", body)
                except Exception:
                    pass
                raise BinanceError(he.code, code, msg) from None
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
                if attempt + 1 >= attempts:
                    raise
                time.sleep(0.5 * (attempt + 1))
        raise RuntimeError("Запрос не выполнен")

    # public
    def sync_time(self) -> None:
        srv = self.request("GET", "/fapi/v1/time")
        self.time_offset_ms = int(srv["serverTime"]) - int(time.time() * 1000)

    def book(self, symbol: str) -> Tuple[float, float]:
        b = self.request("GET", "/fapi/v1/ticker/bookTicker", {"symbol": symbol})
        return float(b["bidPrice"]), float(b["askPrice"])

    def exchange_symbol(self, symbol: str) -> dict:
        info = self.request("GET", "/fapi/v1/exchangeInfo")
        for s in info.get("symbols", []):
            if s.get("symbol") == symbol:
                return s
        raise RuntimeError(f"Символ {symbol} не найден на тестнете")

    # signed
    def account(self) -> dict:
        return self.request("GET", "/fapi/v2/account", signed=True)

    def position_amt(self, symbol: str) -> Tuple[float, float]:
        rows = self.request("GET", "/fapi/v2/positionRisk", {"symbol": symbol}, signed=True)
        for p in rows:
            if p.get("symbol") == symbol and p.get("positionSide", "BOTH") == "BOTH":
                return float(p.get("positionAmt", 0)), float(p.get("entryPrice", 0))
        return 0.0, 0.0

    def dual_side(self) -> bool:
        return bool(self.request("GET", "/fapi/v1/positionSide/dual", signed=True).get("dualSidePosition"))

    def set_margin_type(self, symbol: str, mt: str) -> None:
        try:
            self.request("POST", "/fapi/v1/marginType", {"symbol": symbol, "marginType": mt}, signed=True)
        except BinanceError as e:
            if e.code != -4046:
                raise

    def set_leverage(self, symbol: str, lev: int) -> dict:
        return self.request("POST", "/fapi/v1/leverage", {"symbol": symbol, "leverage": lev}, signed=True)

    def limit_gtx(self, symbol: str, side: str, qty: float, price: float, reduce_only: bool, cid: str) -> dict:
        p = {"symbol": symbol, "side": side, "type": "LIMIT", "timeInForce": "GTX",
             "quantity": f"{qty:.3f}", "price": f"{price:.1f}", "newClientOrderId": cid,
             "newOrderRespType": "RESULT"}
        if reduce_only:
            p["reduceOnly"] = "true"
        return self.request("POST", "/fapi/v1/order", p, signed=True)

    def market_reduce(self, symbol: str, side: str, qty: float, cid: str) -> dict:
        p = {"symbol": symbol, "side": side, "type": "MARKET", "quantity": f"{qty:.3f}",
             "reduceOnly": "true", "newClientOrderId": cid, "newOrderRespType": "RESULT"}
        return self.request("POST", "/fapi/v1/order", p, signed=True)

    def query(self, symbol: str, order_id: int) -> dict:
        return self.request("GET", "/fapi/v1/order", {"symbol": symbol, "orderId": order_id}, signed=True)

    def cancel(self, symbol: str, order_id: int) -> dict:
        return self.request("DELETE", "/fapi/v1/order", {"symbol": symbol, "orderId": order_id}, signed=True)

    def open_orders(self, symbol: str) -> list:
        return self.request("GET", "/fapi/v1/openOrders", {"symbol": symbol}, signed=True)

    def user_trades(self, symbol: str, order_id: int) -> list:
        return self.request("GET", "/fapi/v1/userTrades", {"symbol": symbol, "orderId": order_id}, signed=True)


# --------------------------------------------------------------------------- #
# Учёт пачки
# --------------------------------------------------------------------------- #
class Basket:
    def __init__(self, side: str, ts: float):
        self.side = side                  # BUY (лонг) / SELL (шорт)
        self.open_ts = ts
        self.entries: List[Tuple[float, float]] = []   # (qty, price)
        self.entry_fee_actual = 0.0
        self.entry_fee_stress = 0.0
        self.exit_qty = 0.0
        self.exit_value = 0.0
        self.exit_fee_actual = 0.0
        self.exit_fee_stress = 0.0
        self.extreme: Optional[float] = None
        self.reversal_seen = False
        self.first_entry: Optional[float] = None
        self.last_entry: Optional[float] = None

    @property
    def qty_open(self) -> float:
        return round(sum(q for q, _ in self.entries) - self.exit_qty, 6)

    @property
    def qty_total(self) -> float:
        return round(sum(q for q, _ in self.entries), 6)

    @property
    def count(self) -> int:
        return len(self.entries)

    @property
    def avg_entry(self) -> float:
        q = sum(q for q, _ in self.entries)
        return sum(q * p for q, p in self.entries) / q if q > 0 else 0.0

    def add_entry(self, qty: float, price: float, maker: bool) -> None:
        self.entries.append((qty, price))
        notional = qty * price
        self.entry_fee_actual += notional * (MAKER_FEE_ACTUAL if maker else TAKER_FEE_ACTUAL)
        self.entry_fee_stress += notional * MAKER_FEE_STRESS
        if self.first_entry is None:
            self.first_entry = price
        self.last_entry = price

    def add_exit(self, qty: float, price: float, maker: bool) -> None:
        self.exit_qty = round(self.exit_qty + qty, 6)
        self.exit_value += qty * price
        notional = qty * price
        self.exit_fee_actual += notional * (MAKER_FEE_ACTUAL if maker else TAKER_FEE_ACTUAL)
        self.exit_fee_stress += notional * MAKER_FEE_STRESS

    def gross_if_close(self, price: float) -> float:
        q = self.qty_open
        if self.side == "BUY":
            return (price - self.avg_entry) * q
        return (self.avg_entry - price) * q

    def net_if_close(self, price: float, exit_fee_rate: float, fee_mode: str = "actual") -> float:
        """Чистый результат, если закрыть остаток пачки по цене price."""
        entry_fee = self.entry_fee_actual if fee_mode == "actual" else self.entry_fee_stress
        exit_fee_done = self.exit_fee_actual if fee_mode == "actual" else self.exit_fee_stress
        gross_done = self._gross_done()
        return gross_done + self.gross_if_close(price) - entry_fee - exit_fee_done - self.qty_open * price * exit_fee_rate

    def _gross_done(self) -> float:
        if self.exit_qty <= 0:
            return 0.0
        avg_exit = self.exit_value / self.exit_qty
        if self.side == "BUY":
            return (avg_exit - self.avg_entry) * self.exit_qty
        return (self.avg_entry - avg_exit) * self.exit_qty

    def final(self) -> dict:
        gross = self._gross_done()
        return {
            "gross": gross,
            "fee_actual": self.entry_fee_actual + self.exit_fee_actual,
            "net_actual": gross - self.entry_fee_actual - self.exit_fee_actual,
            "fee_stress": self.entry_fee_stress + self.exit_fee_stress,
            "net_stress": gross - self.entry_fee_stress - self.exit_fee_stress,
            "avg_exit": self.exit_value / self.exit_qty if self.exit_qty > 0 else 0.0,
        }

    def to_dict(self) -> dict:
        d = dict(self.__dict__)
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "Basket":
        b = cls(d["side"], d["open_ts"])
        for k, v in d.items():
            setattr(b, k, v)
        b.entries = [tuple(x) for x in b.entries]
        return b


# --------------------------------------------------------------------------- #
# Бот
# --------------------------------------------------------------------------- #
class MakerFlipperKing:
    def __init__(self, a: argparse.Namespace, client: TestnetClient):
        self.a = a
        self.c = client
        self.sym = a.symbol
        self.logs = a.log_dir
        os.makedirs(self.logs, exist_ok=True)
        self.state_path = os.path.join(self.logs, "flipperking_testnet_state.json")
        self.hb_path = os.path.join(self.logs, "heartbeat")
        self.basket: Optional[Basket] = None
        self.order: Optional[dict] = None       # активный ордер бота
        self.order_filled_seen = 0.0
        self.last_sync_check = 0.0
        self.sync_interval = 5.0
        self.last_bid = 0.0
        self.last_ask = 0.0
        self.realized_actual = 0.0
        self.realized_stress = 0.0
        self.consec_losses = 0
        self.pause_until = 0.0
        self.basket_starts: List[float] = []
        self.last_close_side: Optional[str] = None
        self.prev_mid: Optional[float] = None
        self.tick_size = 0.1
        self.running = True
        self.last_status_log = 0.0
        self.cid_seq = 0
        self.exit_blocked_logged = False
        self.load_state()

    # ---------------- state / heartbeat ----------------
    def load_state(self) -> None:
        if not os.path.isfile(self.state_path):
            return
        try:
            with open(self.state_path, "r", encoding="utf-8") as f:
                s = json.load(f)
            self.realized_actual = s.get("realized_actual", 0.0)
            self.realized_stress = s.get("realized_stress", 0.0)
            self.consec_losses = s.get("consec_losses", 0)
            self.pause_until = s.get("pause_until", 0.0)
            self.basket_starts = s.get("basket_starts", [])
            self.last_close_side = s.get("last_close_side")
            if s.get("basket"):
                self.basket = Basket.from_dict(s["basket"])
            self.order = s.get("order")
            if self.order is not None and not self.order.get("kind"):
                self.order["kind"] = self._infer_kind(self.order)
            self.order_filled_seen = s.get("order_filled_seen", 0.0)
            log.info("Состояние восстановлено: пачка=%s, активный ордер=%s, реализ. Net=%.4f",
                     self.basket.side if self.basket else "нет", self.order.get("orderId") if self.order else "нет",
                     self.realized_actual)
        except Exception as e:
            log.warning("Не удалось восстановить состояние: %s", e)

    def save_state(self, bid: float, ask: float) -> None:
        b = self.basket
        floating = None
        if b and b.qty_open > 0:
            px = bid if b.side == "BUY" else ask
            floating = {"gross": round(b.gross_if_close(px) + b._gross_done(), 4),
                        "net_actual": round(b.net_if_close(px, MAKER_FEE_ACTUAL), 4),
                        "net_stress": round(b.net_if_close(px, MAKER_FEE_STRESS, "stress"), 4)}
        s = {
            "updated": fmt_ts(), "updated_ts": now_ts(), "pid": os.getpid(), "version": VERSION,
            "symbol": self.sym, "base_url": self.c.base_url, "bid": bid, "ask": ask,
            "deposit_usd": self.a.deposit,
            "virtual_balance_actual": round(self.a.deposit + self.realized_actual, 4),
            "virtual_balance_stress": round(self.a.deposit + self.realized_stress, 4),
            "realized_actual": self.realized_actual, "realized_stress": self.realized_stress,
            "consec_losses": self.consec_losses, "pause_until": self.pause_until,
            "basket_starts": self.basket_starts[-50:], "last_close_side": self.last_close_side,
            "basket": b.to_dict() if b else None, "floating": floating,
            "order": self.order, "order_filled_seen": self.order_filled_seen,
        }
        atomic_write_json(self.state_path, s)
        self.touch_heartbeat()

    def touch_heartbeat(self) -> None:
        try:
            with open(self.hb_path, "w") as f:
                f.write(str(now_ts()))
        except OSError:
            pass

    def _infer_kind(self, o: dict) -> str:
        ro = o.get("reduceOnly")
        if ro is True or str(ro).lower() == "true":
            return "exit"
        return "add" if self.basket is not None else "entry"

    # ---------------- journals ----------------
    def _append_csv(self, name: str, header: List[str], row: List) -> None:
        path = os.path.join(self.logs, name)
        new = not os.path.isfile(path)
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if new:
                w.writerow(header)
            w.writerow(row)

    def log_order(self, event: str, o: dict, note: str = "") -> None:
        self._append_csv("orders_testnet.csv",
                         ["time_utc5", "event", "orderId", "clientOrderId", "side", "type", "timeInForce",
                          "reduceOnly", "price", "origQty", "executedQty", "status", "note"],
                         [fmt_ts(), event, o.get("orderId"), o.get("clientOrderId"), o.get("side"),
                          o.get("type"), o.get("timeInForce"), o.get("reduceOnly"), o.get("price"),
                          o.get("origQty"), o.get("executedQty"), o.get("status"), note])
        log.info("ОРДЕР %s id=%s %s %s tif=%s reduceOnly=%s price=%s qty=%s exec=%s status=%s %s", event,
                 o.get("orderId"), o.get("side"), o.get("type"), o.get("timeInForce"), o.get("reduceOnly"),
                 o.get("price"), o.get("origQty"), o.get("executedQty"), o.get("status"), note)

    def record_basket_close(self, reason: str) -> None:
        b = self.basket
        r = b.final()
        ts = now_ts()
        self.realized_actual += r["net_actual"]
        self.realized_stress += r["net_stress"]
        self._append_csv("baskets_testnet.csv",
                         ["close_time_utc5", "open_time_utc5", "side", "positions", "qty", "first_entry",
                          "avg_entry", "avg_exit", "gross", "fee_actual", "net_actual", "fee_stress_0.02pct",
                          "net_stress_0.02pct", "reason", "virtual_balance_actual", "virtual_balance_stress"],
                         [fmt_ts(ts), fmt_ts(b.open_ts), b.side, b.count, f"{b.qty_total:.3f}",
                          f"{b.first_entry:.1f}", f"{b.avg_entry:.2f}", f"{r['avg_exit']:.2f}",
                          f"{r['gross']:.4f}", f"{r['fee_actual']:.4f}", f"{r['net_actual']:.4f}",
                          f"{r['fee_stress']:.4f}", f"{r['net_stress']:.4f}", reason,
                          f"{self.a.deposit + self.realized_actual:.4f}",
                          f"{self.a.deposit + self.realized_stress:.4f}"])
        self.update_daily_stats(ts, r, reason)
        log.info("ПАЧКА ЗАКРЫТА %s %s поз=%d gross=%.4f fee=%.4f Net=%.4f (стресс 0.02%%: %.4f) причина=%s | баланс от $%.2f: %.4f",
                 fmt_ts(ts), b.side, b.count, r["gross"], r["fee_actual"], r["net_actual"], r["net_stress"],
                 reason, self.a.deposit, self.a.deposit + self.realized_actual)
        if r["net_actual"] < 0:
            self.consec_losses += 1
            if self.consec_losses >= self.a.max_consec_losses:
                self.pause_until = ts + self.a.loss_pause_sec
                self.consec_losses = 0
                log.warning("РИСК: %d убыточных пачек подряд -> пауза до %s", self.a.max_consec_losses,
                            fmt_ts(self.pause_until))
        else:
            self.consec_losses = 0
        self.last_close_side = b.side
        self.basket = None
        self.exit_blocked_logged = False

    def update_daily_stats(self, ts: float, r: dict, reason: str) -> None:
        path = os.path.join(self.logs, "daily_stats.json")
        stats = {}
        if os.path.isfile(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    stats = json.load(f)
            except Exception:
                stats = {}
        days = stats.setdefault("days", {})
        d = days.setdefault(day_key(ts), {"baskets": 0, "plus_actual": 0, "minus_actual": 0,
                                          "plus_stress": 0, "minus_stress": 0, "gross": 0.0,
                                          "fee_actual": 0.0, "net_actual": 0.0, "fee_stress": 0.0,
                                          "net_stress": 0.0, "emergency_stops": 0})
        d["baskets"] += 1
        d["plus_actual" if r["net_actual"] >= 0 else "minus_actual"] += 1
        d["plus_stress" if r["net_stress"] >= 0 else "minus_stress"] += 1
        d["gross"] += r["gross"]
        d["fee_actual"] += r["fee_actual"]
        d["net_actual"] += r["net_actual"]
        d["fee_stress"] += r["fee_stress"]
        d["net_stress"] += r["net_stress"]
        if reason == "EMERGENCY_STOP":
            d["emergency_stops"] += 1
        for dd in days.values():
            n = max(dd["baskets"], 1)
            dd["avg_net_actual"] = dd["net_actual"] / n
            dd["avg_net_stress"] = dd["net_stress"] / n
            dd["balance_actual"] = self.a.deposit + sum(x["net_actual"] for x in days.values())
        for dd in days.values():
            for k in list(dd.keys()):
                if isinstance(dd[k], float):
                    dd[k] = round(dd[k], 6)
        stats["deposit_usd"] = self.a.deposit
        stats["timezone"] = "UTC+5"
        stats["fee_model"] = {"actual_maker": MAKER_FEE_ACTUAL, "actual_taker": TAKER_FEE_ACTUAL,
                              "stress_maker": MAKER_FEE_STRESS}
        stats["updated"] = fmt_ts()
        atomic_write_json(path, stats)
        csv_path = os.path.join(self.logs, "daily_stats.csv")
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["date_utc5", "baskets", "plus_actual", "minus_actual", "avg_net_actual", "net_actual",
                        "fee_actual", "plus_stress_0.02pct", "minus_stress_0.02pct", "avg_net_stress",
                        "net_stress", "fee_stress", "gross", "emergency_stops"])
            for k in sorted(days):
                dd = days[k]
                w.writerow([k, dd["baskets"], dd["plus_actual"], dd["minus_actual"], f"{dd['avg_net_actual']:.4f}",
                            f"{dd['net_actual']:.4f}", f"{dd['fee_actual']:.4f}", dd["plus_stress"],
                            dd["minus_stress"], f"{dd['avg_net_stress']:.4f}", f"{dd['net_stress']:.4f}",
                            f"{dd['fee_stress']:.4f}", f"{dd['gross']:.4f}", dd["emergency_stops"]])

    # ---------------- helpers ----------------
    def cid(self, tag: str) -> str:
        self.cid_seq += 1
        return f"fk_{tag}_{int(now_ts())}_{self.cid_seq}"

    def round_price(self, p: float) -> float:
        return round(round(p / self.tick_size) * self.tick_size, 1)

    def fill_info(self, o: dict) -> Tuple[float, float, bool]:
        """(исполненный объём, средняя цена, maker?)"""
        ex = float(o.get("executedQty", 0) or 0)
        px = float(o.get("avgPrice", 0) or 0)
        if px <= 0:
            cq = float(o.get("cumQuote", 0) or 0)
            if cq > 0 and ex > 0:
                px = cq / ex
            else:
                px = float(o.get("price", 0) or 0)
        maker = o.get("timeInForce") == "GTX"
        try:
            tr = self.c.user_trades(self.sym, int(o["orderId"]))
            if tr:
                q = sum(float(t["qty"]) for t in tr)
                if q > 0:
                    px = sum(float(t["qty"]) * float(t["price"]) for t in tr) / q
                    ex = max(ex, q)
                maker = all(bool(t.get("maker")) for t in tr)
        except Exception as e:
            log.debug("userTrades: %s", e)
        if px <= 0:
            px = float(o.get("price", 0) or 0)
        return ex, px, maker

    def place_gtx(self, side: str, qty: float, price: float, reduce_only: bool, kind: str) -> bool:
        price = self.round_price(price)
        try:
            o = self.c.limit_gtx(self.sym, side, qty, price, reduce_only, self.cid(kind))
        except BinanceError as e:
            if e.code in (-5022, -2021) or "post only" in str(e.msg).lower():
                log.info("GTX отклонён (пересёк бы стакан) %s %s @ %.1f — повтор на следующем тике", side, kind, price)
            else:
                log.warning("Ошибка постановки GTX %s %s @ %.1f: %s", side, kind, price, e)
            return False
        o["kind"] = kind
        o["placed_ts"] = now_ts()
        self.order = o
        self.order_filled_seen = 0.0
        self.log_order("PLACED", o, kind)
        if o.get("status") == "FILLED":
            self.order = None
            self.order_filled_seen = 0.0
            self.on_order_final(o)
        return True

    def cancel_active(self) -> Optional[dict]:
        """Отменяет активный ордер, возвращает его финальное состояние (с учётом частичного исполнения)."""
        if not self.order:
            return None
        oid = int(self.order["orderId"])
        try:
            self.c.cancel(self.sym, oid)
        except BinanceError as e:
            log.info("Отмена %s: %s (возможно уже исполнен)", oid, e)
        try:
            o = self.c.query(self.sym, oid)
        except Exception as e:
            log.warning("Не удалось получить статус ордера %s: %s — ордер остаётся под наблюдением", oid, e)
            return None
        o["kind"] = self.order.get("kind") or self._infer_kind(self.order)
        self.log_order("CANCELLED" if o.get("status") == "CANCELED" else "FINAL", o, o.get("kind", ""))
        self.order = None
        return o

    def poll_order(self) -> None:
        if not self.order:
            return
        try:
            o = self.c.query(self.sym, int(self.order["orderId"]))
        except Exception as e:
            log.warning("Статус ордера: %s", e)
            return
        o["kind"] = self.order.get("kind")
        st = o.get("status")
        if st in ("FILLED", "CANCELED", "EXPIRED", "REJECTED", "EXPIRED_IN_MATCH"):
            self.log_order(st, o, o.get("kind", ""))
            self.order = None
            self.order_filled_seen = 0.0
            self.on_order_final(o)
        else:
            self.order.update({k: o.get(k) for k in ("status", "executedQty", "avgPrice")})
            if st == "PARTIALLY_FILLED":
                self.account_partial(self.order)

    def _account_fill(self, o: dict, final: bool) -> None:
        """Учитывает НОВУЮ исполненную часть ордера (дельта к уже учтённому объёму order_filled_seen).
        Для незавершённого ордера (final=False) учитывается только частичное исполнение."""
        cum = float(o.get("executedQty", 0) or 0)
        delta = round(cum - float(self.order_filled_seen or 0.0), 6)
        if final:
            self.order_filled_seen = 0.0
        if delta <= 1e-9:
            return
        _, px, maker = self.fill_info(o)
        if not final:
            self.order_filled_seen = cum
        kind = o.get("kind") or self._infer_kind(o)
        if kind in ("entry", "add"):
            side = o.get("side")
            if self.basket is None:
                self.basket = Basket(side, now_ts())
                self.basket_starts.append(now_ts())
                log.info("НОВАЯ ПАЧКА %s: вход %.3f @ %.2f (%s)", side, delta, px, "maker" if maker else "taker")
            else:
                if self.basket.side != side:
                    log.warning("Исполнение %s при пачке %s — пропуск учёта входа", side, self.basket.side)
                    return
                log.info("ДОБОР %s: %.3f @ %.2f (в пачке %d -> %d)", side, delta, px, self.basket.count,
                         self.basket.count + 1)
            self.basket.add_entry(delta, px, maker)
        elif kind in ("exit", "emergency"):
            if self.basket:
                self.basket.add_exit(delta, px, maker)
                log.info("ВЫХОД (%s) %.3f @ %.2f, осталось %.3f", "мейкер" if maker else "тейкер", delta, px,
                         self.basket.qty_open)
                if self.basket.qty_open <= 1e-9:
                    self.record_basket_close("EMERGENCY_STOP" if kind == "emergency" else "REVERSAL_NET_PLUS")

    def on_order_final(self, o: dict) -> None:
        self._account_fill(o, final=True)

    def account_partial(self, o: dict) -> None:
        self._account_fill(o, final=False)

    # ---------------- exchange sync (биржа = источник истины) ----------------
    def sync_with_exchange(self, reason: str = "периодическая проверка") -> bool:
        """Сверяет объём пачки бота с реальной позицией BTCUSDC на бирже и устраняет рассинхронизацию.
        Возвращает True, если сверка выполнена."""
        try:
            amt, entry = self.c.position_amt(self.sym)
        except Exception as e:
            log.warning("Сверка с биржей не удалась: %s", e)
            return False
        exch = round(abs(amt), 6)
        b = self.basket
        local = round(b.qty_open, 6) if b else 0.0
        if exch <= 1e-9:
            if b is not None:
                log.warning("СВЕРКА (%s): на бирже позиции нет, а бот считает пачку %s %.3f — закрытие вне бота, сброс пачки",
                            reason, b.side, local)
                self.basket = None
                self.exit_blocked_logged = False
            return True
        side = "BUY" if amt > 0 else "SELL"
        if b is not None and b.side != side:
            log.warning("СВЕРКА (%s): сторона позиции на бирже %s %.3f != пачка %s — пачка пересобрана по бирже",
                        reason, side, exch, b.side)
            b = None
        if b is not None and abs(local - exch) < 1e-6:
            return True
        if b is None:
            nb = Basket(side, now_ts())
            n = max(1, int(round(exch / self.a.lot)))
            for _ in range(n):
                nb.add_entry(exch / n, entry, True)
            self.basket = nb
            log.warning("СВЕРКА (%s): принята позиция на бирже %s %.3f @ %.2f как пачка из %d поз.",
                        reason, side, exch, entry, n)
            return True
        if exch > local:
            diff = round(exch - local, 6)
            n = max(1, int(round(diff / self.a.lot)))
            px = entry if entry > 0 else b.avg_entry
            for _ in range(n):
                b.add_entry(diff / n, px, True)
            log.warning("СВЕРКА (%s): на бирже %.3f, бот считал %.3f — добавлено %.3f по цене входа биржи %.2f (поз. %d)",
                        reason, exch, local, diff, px, b.count)
        else:
            # лишний объём в учёте бота не был реальной сделкой — убираем его из входов (с конца), без записи выхода
            excess = round(local - exch, 6)
            while excess > 1e-9 and b.entries:
                q, pr = b.entries[-1]
                if q <= excess + 1e-9:
                    b.entries.pop()
                    b.entry_fee_actual -= q * pr * MAKER_FEE_ACTUAL
                    b.entry_fee_stress -= q * pr * MAKER_FEE_STRESS
                    excess = round(excess - q, 6)
                else:
                    b.entries[-1] = (round(q - excess, 6), pr)
                    b.entry_fee_actual -= excess * pr * MAKER_FEE_ACTUAL
                    b.entry_fee_stress -= excess * pr * MAKER_FEE_STRESS
                    excess = 0.0
            if b.entries:
                b.last_entry = b.entries[-1][1]
                b.first_entry = b.entries[0][1]
            log.warning("СВЕРКА (%s): бот считал %.3f, на бирже только %.3f — пачка уменьшена до объёма биржи (поз. %d)",
                        reason, local, exch, b.count)
        return True

    # ---------------- logic ----------------
    def daily_net_today(self) -> float:
        path = os.path.join(self.logs, "daily_stats.json")
        if not os.path.isfile(path):
            return 0.0
        try:
            with open(path, "r", encoding="utf-8") as f:
                return float(json.load(f).get("days", {}).get(day_key(), {}).get("net_actual", 0.0))
        except Exception:
            return 0.0

    def can_open_new(self) -> Tuple[bool, str]:
        t = now_ts()
        if t < self.pause_until:
            return False, "пауза после серии убытков до " + fmt_ts(self.pause_until)
        dn = self.daily_net_today()
        if dn <= -abs(self.a.daily_loss_limit):
            return False, f"дневной стоп: Net за день {dn:.2f}"
        self.basket_starts = [x for x in self.basket_starts if t - x < 3600]
        if self.a.max_baskets_per_hour > 0 and len(self.basket_starts) >= self.a.max_baskets_per_hour:
            return False, "лимит пачек в час"
        return True, ""

    def choose_direction(self, bid: float, ask: float) -> Optional[str]:
        mid = (bid + ask) / 2
        if self.a.direction_mode == "flip" and self.last_close_side:
            return "SELL" if self.last_close_side == "BUY" else "BUY"
        if self.prev_mid is None or abs(mid - self.prev_mid) < self.tick_size:
            self.prev_mid = mid if self.prev_mid is None else self.prev_mid
            return None
        d = "BUY" if mid > self.prev_mid else "SELL"
        self.prev_mid = mid
        return d

    def step(self, bid: float, ask: float) -> None:
        self.poll_order()
        b = self.basket

        # ---------- нет пачки ----------
        if b is None:
            if self.order:  # ждём исполнения первого входа
                o = self.order
                want = bid if o["side"] == "BUY" else ask
                if abs(float(o["price"]) - want) >= self.tick_size - 1e-9 or now_ts() - o.get("placed_ts", 0) > 10:
                    side = o["side"]
                    fin = self.cancel_active()
                    if fin:
                        self.on_order_final(fin)
                    if self.basket is None:
                        self.place_gtx(side, self.a.lot, bid if side == "BUY" else ask, False, "entry")
                return
            ok, why = self.can_open_new()
            if not ok:
                if now_ts() - self.last_status_log > 60:
                    log.info("Новая пачка не открывается: %s", why)
                    self.last_status_log = now_ts()
                return
            d = self.choose_direction(bid, ask)
            if d:
                self.place_gtx(d, self.a.lot, bid if d == "BUY" else ask, False, "entry")
            return

        # ---------- есть пачка ----------
        exit_px_maker = ask if b.side == "BUY" else bid      # цена мейкер-закрытия
        exit_px_market = bid if b.side == "BUY" else ask     # цена рыночного закрытия
        if b.side == "BUY":
            b.extreme = bid if b.extreme is None else max(b.extreme, bid)
            pullback = b.extreme - bid
        else:
            b.extreme = ask if b.extreme is None else min(b.extreme, ask)
            pullback = ask - b.extreme

        # аварийный стоп (рыночный, reduceOnly) — единственный выход в минус
        net_market = b.net_if_close(exit_px_market, TAKER_FEE_ACTUAL)
        if net_market <= -abs(self.a.emergency_stop):
            log.warning("АВАРИЙНЫЙ СТОП: плавающий Net=%.4f <= -%.2f", net_market, abs(self.a.emergency_stop))
            self.emergency_close()
            return

        if pullback >= self.a.reversal_pullback - 1e-9 and not b.reversal_seen:
            b.reversal_seen = True
            log.info("РАЗВОРОТ: откат %.2f от экстремума %.1f (%s)", pullback, b.extreme, b.side)

        net_exit = b.net_if_close(exit_px_maker, MAKER_FEE_ACTUAL)
        if self.a.gate_fee == "stress":
            net_exit_gate = b.net_if_close(exit_px_maker, MAKER_FEE_STRESS, "stress")
        else:
            net_exit_gate = net_exit

        if b.reversal_seen:
            # снять недоисполненный добор
            if self.order and self.order.get("kind") in ("entry", "add"):
                fin = self.cancel_active()
                if fin:
                    self.on_order_final(fin)
                    b = self.basket
                    if b is None:
                        return
            if net_exit_gate >= 0.0:
                close_side = "SELL" if b.side == "BUY" else "BUY"
                if self.order and self.order.get("kind") == "exit":
                    if abs(float(self.order["price"]) - exit_px_maker) >= self.tick_size - 1e-9:
                        fin = self.cancel_active()
                        if fin:
                            self.on_order_final(fin)
                        if self.basket and self.basket.qty_open > 0:
                            nb = self.basket
                            npx = ask if nb.side == "BUY" else bid
                            gate = nb.net_if_close(npx, MAKER_FEE_STRESS if self.a.gate_fee == "stress" else MAKER_FEE_ACTUAL,
                                                   "stress" if self.a.gate_fee == "stress" else "actual")
                            if gate >= 0.0:
                                self.place_gtx(close_side, nb.qty_open, npx, True, "exit")
                    return
                if not self.order:
                    self.sync_with_exchange("перед закрытием")
                    b = self.basket
                    if b is None or b.qty_open <= 1e-9:
                        return
                    close_side = "SELL" if b.side == "BUY" else "BUY"
                    log.info("ЗАКРЫТИЕ ПАЧКИ разрешено: Net при выходе %.4f >= 0, GTX reduceOnly %s %.3f @ %.1f",
                             net_exit_gate, close_side, b.qty_open, exit_px_maker)
                    self.place_gtx(close_side, b.qty_open, exit_px_maker, True, "exit")
                return
            # Net < 0: убыточную пачку целиком не закрываем
            if self.order and self.order.get("kind") == "exit":
                fin = self.cancel_active()
                if fin:
                    self.on_order_final(fin)
            if not self.exit_blocked_logged:
                log.info("РАЗВОРОТ, но Net=%.4f < 0 -> пачка %s (%d поз.) удерживается до Net >= 0; защита — аварийный стоп -%.2f",
                         net_exit_gate, b.side, b.count, abs(self.a.emergency_stop))
                self.exit_blocked_logged = True
            return

        # тренд продолжается: добор через шаг
        if self.order:
            o = self.order
            if o.get("kind") in ("entry", "add"):
                want = bid if o["side"] == "BUY" else ask
                if abs(float(o["price"]) - want) >= self.a.requote_dist - 1e-9:
                    kind, side = o["kind"], o["side"]
                    fin = self.cancel_active()
                    if fin:
                        self.on_order_final(fin)
                    if self.basket and kind == "add" and not self.basket.reversal_seen:
                        self.place_gtx(side, self.a.lot, bid if side == "BUY" else ask, False, "add")
            return
        if b.count < self.a.max_positions and b.last_entry is not None:
            if b.side == "BUY" and bid >= b.last_entry + self.a.step - 1e-9:
                self.place_gtx("BUY", self.a.lot, bid, False, "add")
            elif b.side == "SELL" and ask <= b.last_entry - self.a.step + 1e-9:
                self.place_gtx("SELL", self.a.lot, ask, False, "add")

    def emergency_close(self) -> None:
        if self.order:
            fin = self.cancel_active()
            if fin:
                self.on_order_final(fin)
        self.sync_with_exchange("перед аварийным закрытием")
        b = self.basket
        if b is None or b.qty_open <= 1e-9:
            return
        side = "SELL" if b.side == "BUY" else "BUY"
        for attempt in range(5):
            try:
                o = self.c.market_reduce(self.sym, side, b.qty_open, self.cid("emg"))
                o["kind"] = "emergency"
                self.log_order("EMERGENCY", o, "MARKET reduceOnly")
                ex, px, maker = self.fill_info(o)
                if ex <= 0:
                    time.sleep(0.3)
                    q = self.c.query(self.sym, int(o["orderId"]))
                    ex, px, maker = self.fill_info(q)
                if ex > 0:
                    b.add_exit(ex, px, maker)
                if b.qty_open <= 1e-9:
                    self.record_basket_close("EMERGENCY_STOP")
                    return
            except Exception as e:
                log.error("Аварийное закрытие, попытка %d: %s", attempt + 1, e)
                time.sleep(0.5)
        log.error("Аварийное закрытие не завершено, остаток %.3f — повтор на следующем тике", b.qty_open)

    def reconcile_startup(self) -> None:
        """Сверка при старте. Биржа — источник истины: сначала учитываем завершённый сохранённый ордер
        только как закрытие (дельтой), затем приводим пачку к реальной позиции positionAmt.
        Исполнение входного/доборного ордера, уже отражённое в позиции биржи, повторно НЕ учитывается."""
        for attempt in range(10):
            try:
                saved = dict(self.order) if self.order else None
                final_saved = None
                if saved:
                    try:
                        o = self.c.query(self.sym, int(saved["orderId"]))
                    except BinanceError as e:
                        if e.code == -2013:  # ордер не найден
                            o = None
                            self.order = None
                        else:
                            raise
                    if o is not None:
                        o["kind"] = saved.get("kind") or self._infer_kind(saved)
                        if o.get("status") in ("FILLED", "CANCELED", "EXPIRED", "REJECTED", "EXPIRED_IN_MATCH"):
                            final_saved = o
                            self.order = None
                        else:
                            self.order.update(o)
                            self.order["kind"] = o["kind"]
                # осиротевшие открытые ордера бота (только BTCUSDC, только clientOrderId fk_)
                for oo in self.c.open_orders(self.sym):
                    if str(oo.get("clientOrderId", "")).startswith("fk_") and \
                            (not self.order or oo["orderId"] != self.order.get("orderId")):
                        try:
                            self.c.cancel(self.sym, int(oo["orderId"]))
                            log.info("Снят осиротевший ордер бота %s", oo["orderId"])
                        except Exception as e:
                            log.warning("Не снят ордер %s: %s", oo["orderId"], e)
                if final_saved is not None:
                    self.log_order(final_saved.get("status"), final_saved, final_saved.get("kind", ""))
                    if final_saved.get("kind") in ("exit", "emergency"):
                        self.on_order_final(final_saved)
                    else:
                        log.info("Сохранённый ордер %s (%s) завершён со статусом %s, исполнено %s — объём сверяется по позиции биржи",
                                 final_saved.get("orderId"), final_saved.get("kind"), final_saved.get("status"),
                                 final_saved.get("executedQty"))
                        self.order_filled_seen = 0.0
                amt, entry = self.c.position_amt(self.sym)
                self.sync_with_exchange("старт")
                if self.order is not None:
                    # частичное исполнение открытого ордера уже отражено в позиции биржи
                    self.order_filled_seen = float(self.order.get("executedQty", 0) or 0)
                b = self.basket
                log.info("Сверка при старте: позиция биржи %.3f, пачка бота %s %.3f (%d поз.), активный ордер=%s",
                         amt, b.side if b else "нет", b.qty_open if b else 0.0, b.count if b else 0,
                         self.order.get("orderId") if self.order else "нет")
                return
            except Exception as e:
                log.warning("Сверка при старте, попытка %d: %s", attempt + 1, e)
                self.touch_heartbeat()
                time.sleep(min(10.0, 1.0 + attempt))
        raise RuntimeError("Сверка при старте не удалась после 10 попыток")

    def run(self) -> None:
        a = self.a
        end = now_ts() + a.duration if a.duration > 0 else None
        last_save = 0.0
        errors = 0
        bid = ask = 0.0
        while self.running:
            try:
                bid, ask = self.c.book(self.sym)
                self.last_bid, self.last_ask = bid, ask
                if self.order is None and now_ts() - self.last_sync_check >= self.sync_interval:
                    self.last_sync_check = now_ts()
                    self.sync_with_exchange()
                self.step(bid, ask)
                errors = 0
            except Exception as e:
                errors += 1
                log.warning("Ошибка цикла (%d): %s", errors, e)
                time.sleep(min(5.0, 0.5 * errors))
            if now_ts() - last_save >= 2.0:
                try:
                    self.save_state(bid, ask)
                except Exception as e:
                    log.warning("Сохранение состояния: %s", e)
                last_save = now_ts()
            if now_ts() - self.last_status_log > a.status_interval:
                b = self.basket
                if b:
                    px = bid if b.side == "BUY" else ask
                    log.info("СТАТУС: пачка %s %d поз. avg=%.2f bid=%.1f ask=%.1f Net(мейкер)=%.4f разворот=%s | баланс %.4f",
                             b.side, b.count, b.avg_entry, bid, ask, b.net_if_close(ask if b.side == "BUY" else bid, MAKER_FEE_ACTUAL),
                             b.reversal_seen, a.deposit + self.realized_actual)
                else:
                    log.info("СТАТУС: пачки нет, bid=%.1f ask=%.1f, ордер=%s | баланс %.4f", bid, ask,
                             self.order.get("orderId") if self.order else "нет", a.deposit + self.realized_actual)
                self.last_status_log = now_ts()
            if end and now_ts() >= end:
                break
            time.sleep(a.poll_interval)
        self.save_state(bid, ask)
        log.info("Бот остановлен. Пачка: %s, активный ордер: %s", self.basket.side if self.basket else "нет",
                 self.order.get("orderId") if self.order else "нет")


def get_keys(a) -> Tuple[str, str]:
    for p in a.env_file:
        load_env_file(p)
    key = os.environ.get("BINANCE_TESTNET_API_KEY", "").strip()
    sec = os.environ.get("BINANCE_TESTNET_API_SECRET", "").strip()
    if not key or not sec:
        key = key or os.environ.get("BINANCE_DEMO_API_KEY", "").strip()
        sec = sec or os.environ.get("BINANCE_DEMO_API_SECRET", "").strip()
    return key, sec


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="FlipperKing Binance Futures Testnet BTCUSDC (Post-Only GTX)")
    p.add_argument("--symbol", default="BTCUSDC")
    p.add_argument("--base-url", default="https://demo-fapi.binance.com", choices=list(ALLOWED_BASES))
    p.add_argument("--lot", type=float, default=0.01)
    p.add_argument("--step", type=float, default=2.0, help="шаг добора, $")
    p.add_argument("--reversal-pullback", type=float, default=1.5, help="откат от экстремума = разворот, $")
    p.add_argument("--emergency-stop", type=float, default=3.0, help="аварийный стоп по Net пачки, $")
    p.add_argument("--max-positions", type=int, default=3)
    p.add_argument("--deposit", type=float, default=100.0)
    p.add_argument("--leverage", type=int, default=20)
    p.add_argument("--margin-type", default="ISOLATED", choices=["ISOLATED", "CROSSED"])
    p.add_argument("--margin-reserve", type=float, default=0.8, help="доля депозита, доступная под маржу")
    p.add_argument("--gate-fee", choices=["actual", "stress"], default="stress",
                   help="какую комиссию учитывать в правиле Net >= 0")
    p.add_argument("--direction-mode", choices=["momentum", "flip"], default="momentum")
    p.add_argument("--requote-dist", type=float, default=0.5, help="переставить вход/добор, если лучшая цена ушла на $, $")
    p.add_argument("--daily-loss-limit", type=float, default=5.0)
    p.add_argument("--max-consec-losses", type=int, default=3)
    p.add_argument("--loss-pause-sec", type=float, default=3600.0)
    p.add_argument("--max-baskets-per-hour", type=int, default=12)
    p.add_argument("--poll-interval", type=float, default=0.3)
    p.add_argument("--status-interval", type=float, default=30.0)
    p.add_argument("--duration", type=float, default=0.0)
    p.add_argument("--log-dir", default=os.path.join(HERE, "logs"))
    p.add_argument("--env-file", action="append", default=[os.path.join(HERE, ".env.testnet"), os.path.join(HERE, ".env")])
    p.add_argument("--check", action="store_true", help="только проверить символ, ключи и аккаунт")
    return p


def main(argv=None) -> int:
    a = build_parser().parse_args(argv)
    if a.symbol != "BTCUSDC":
        sys.stderr.write("Разрешён только символ BTCUSDC (BTCUSDT не трогаем).\n")
        return 6
    os.makedirs(a.log_dir, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.StreamHandler(sys.stdout),
                                  logging.FileHandler(os.path.join(a.log_dir, "flipperking_testnet.log"), encoding="utf-8")])
    logging.Formatter.converter = lambda *args: datetime.now(TZ5).timetuple()
    key, sec = get_keys(a)
    client = TestnetClient(key, sec, a.base_url)
    hb_path = os.path.join(a.log_dir, "heartbeat")

    def _hb_loop():
        # heartbeat пишется независимо от сетевых запросов: краткие SSL-таймауты не вызывают перезапуск
        while True:
            try:
                with open(hb_path, "w") as f:
                    f.write(str(now_ts()))
            except OSError:
                pass
            time.sleep(5.0)
    threading.Thread(target=_hb_loop, name="heartbeat", daemon=True).start()

    def _retry(fn, what, tries=30):
        for i in range(tries):
            try:
                return fn()
            except BinanceError:
                raise
            except Exception as e:
                log.warning("Сеть при старте (%s), попытка %d: %s", what, i + 1, e)
                time.sleep(min(10.0, 1.0 + i * 0.5))
        raise RuntimeError("Старт: сеть недоступна (%s)" % what)

    sym_info = _retry(lambda: client.exchange_symbol(a.symbol), "exchangeInfo")
    bid, ask = _retry(lambda: client.book(a.symbol), "bookTicker")
    log.info("Символ %s на %s: статус %s, контракт %s; bid %.1f ask %.1f", a.symbol, a.base_url,
             sym_info.get("status"), sym_info.get("contractType"), bid, ask)
    log.info("Ключи тестнета: %s", "заданы" if key and sec else "НЕ заданы")
    if not key or not sec:
        log.error("Нет ключей BINANCE_TESTNET_API_KEY / BINANCE_TESTNET_API_SECRET — торговля на тестнете не запускается.")
        return 3
    _retry(client.sync_time, "time")
    try:
        acc = _retry(client.account, "account")
    except BinanceError as e:
        log.error("Подписанный запрос /fapi/v2/account отклонён: %s", e)
        return 4
    assets = {x["asset"]: float(x.get("walletBalance", 0)) for x in acc.get("assets", [])}
    log.info("Аккаунт тестнета доступен: canTrade=%s, баланс USDC=%.4f, USDT=%.4f", acc.get("canTrade"),
             assets.get("USDC", 0.0), assets.get("USDT", 0.0))
    margin_per_pos = a.lot * ask / a.leverage
    max_by_margin = int(a.deposit * a.margin_reserve // margin_per_pos) if margin_per_pos > 0 else 0
    log.info("Депозит $%.2f, плечо %dx: маржа на %.3f BTC ≈ $%.2f; по марже допустимо до %d поз., лимит пачки %d",
             a.deposit, a.leverage, a.lot, margin_per_pos, max_by_margin, a.max_positions)
    if a.max_positions > max_by_margin:
        a.max_positions = max(1, max_by_margin)
        log.warning("Лимит позиций уменьшен до %d по марже депозита", a.max_positions)
    if a.check:
        return 0
    if _retry(client.dual_side, "dualSide"):
        log.error("Включён Hedge Mode — нужен One-way Mode.")
        return 5
    _retry(lambda: client.set_margin_type(a.symbol, a.margin_type), "marginType")
    lev = _retry(lambda: client.set_leverage(a.symbol, a.leverage), "leverage")
    log.info("Маржа %s, плечо %s", a.margin_type, lev.get("leverage"))
    bot = MakerFlipperKing(a, client)
    bot.tick_size = float({f["filterType"]: f for f in sym_info["filters"]}.get("PRICE_FILTER", {}).get("tickSize", 0.1))

    def stop(*_):
        bot.running = False
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    bot.reconcile_startup()
    log.info("СТАРТ FlipperKing testnet maker %s pid=%d в %s UTC+5", a.symbol, os.getpid(), fmt_ts())
    bot.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
