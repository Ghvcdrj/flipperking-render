#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
FLIPPER KING EA (копия MetaTrader-робота с видео) — Binance USDⓈ-M Futures DEMO, BTCUSDC, Hedge Mode.

Механика (как на видео: Strategy Tester Visualization, FLIPPER KING EA, BTCUSD M1):
  * Без индикаторов. Двухсторонняя работа: одновременно и независимо ведутся две пачки —
    LONG (positionSide=LONG) и SHORT (positionSide=SHORT).
  * Постоянная сетка в обе стороны вокруг цены:
      - LONG  набирается ВВЕРХ: вход BUY на уровне last_long + grid_step (первый — ask + grid_step);
      - SHORT набирается ВНИЗ:  вход SELL на уровне last_short - grid_step (первый — bid - grid_step).
    Пока сторона пуста, её уровень «тянется» за ценой (держится на расстоянии grid_step).
  * Режимы входа (--entry-mode):
      maker — уровень сторожится ботом; при достижении ставится LIMIT Post-Only (GTX)
              у лучшей цены (BUY по bestBid, SELL по bestAsk). На реальном Binance BTCUSDC Maker 0%.
      stop  — как в видео: биржевые STOP_MARKET (buy stop выше ask, sell stop ниже bid);
              исполнение тейкером.
  * Фиксированный лот (--lot, 0.01 BTC), без мартингейла.
  * Лимит позиций на сторону (--max-positions-per-side; 0 = авто от депозита и плеча, обе стороны).
  * Без индивидуальных SL/TP: сторона закрывается ЦЕЛИКОМ одной пачкой, когда её чистый
    результат Net (после комиссий входа и ожидаемой комиссии выхода) >= --basket-tp.
  * Мягкая защита депозита: если суммарный результат (реализованный за запуск + плавающий
    обеих сторон) <= --max-drawdown (по умолчанию -$25), обе стороны закрываются рынком и бот
    останавливается (код 7). 0 = отключено.
  * Надёжность: heartbeat в отдельном потоке каждые 5 с, сверка LONG/SHORT с /fapi/v2/positionRisk
    как источником истины, журналы logs/baskets_hedge.csv и logs/daily_stats_hedge.json.
  * Hedge Mode: проверяется GET /fapi/v1/positionSide/dual; если выключен — попытка включить
    POST /fapi/v1/positionSide/dual dualSidePosition=true. Ошибка -4068/-4067 (есть позиции или
    открытые ордера) — понятное сообщение и код выхода 4 (сторож не перезапускает).
  * Разрешены только demo-fapi.binance.com и testnet.binancefuture.com.
Только стандартная библиотека Python 3.9+.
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

VERSION = "1.0-hedge-ea"
TZ5 = timezone(timedelta(hours=5))
ALLOWED_BASES = ("https://testnet.binancefuture.com", "https://demo-fapi.binance.com")
HERE = os.path.dirname(os.path.abspath(__file__))
log = logging.getLogger("flipperking_hedge")

SIDES = ("LONG", "SHORT")
CID_PREFIX = "fkhe"          # метка своих ордеров: чужие ордера бот не трогает
FINAL_STATUSES = ("FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH")
EXIT_HEDGE_BLOCKED = 4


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


def env_default(name: str, default):
    v = os.environ.get(name)
    return default if v is None or v.strip() == "" else v.strip()


# --------------------------------------------------------------------------- #
# REST-клиент демо
# --------------------------------------------------------------------------- #
class BinanceError(RuntimeError):
    def __init__(self, status: int, code: Optional[int], msg: str):
        super().__init__(f"HTTP {status} code={code}: {msg}")
        self.status = status
        self.code = code
        self.msg = msg


class DemoClient:
    def __init__(self, api_key: str, api_secret: str, base_url: str, timeout: float = 8.0):
        base_url = base_url.rstrip("/")
        if base_url not in ALLOWED_BASES:
            raise ValueError("Разрешены только демо-эндпоинты Binance Futures: " + ", ".join(ALLOWED_BASES))
        self.base_url = base_url
        self.api_key = api_key
        self._secret = api_secret.encode()
        self.timeout = timeout
        self.time_offset_ms = 0

    def request(self, method: str, path: str, params: Optional[dict] = None, signed: bool = False):
        params = dict(params or {})
        headers = {"User-Agent": "flipper-king-hedge/" + VERSION}
        if signed:
            if not self.api_key or not self._secret:
                raise RuntimeError("Не заданы ключи Binance Futures Demo")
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
        # GET/DELETE идемпотентны — кратковременные сетевые сбои повторяем; POST ордеров не повторяем.
        attempts = 3 if method in ("GET", "DELETE") else 1
        for attempt in range(attempts):
            req = urllib.request.Request(url, data=data, method=method, headers=headers)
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
                if code == -1021 and attempt + 1 < attempts:
                    try:
                        self.sync_time()
                    except Exception:
                        pass
                    continue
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
        raise RuntimeError(f"Символ {symbol} не найден на демо")

    # signed
    def account(self) -> dict:
        return self.request("GET", "/fapi/v2/account", signed=True)

    def position_risk(self) -> list:
        return self.request("GET", "/fapi/v2/positionRisk", signed=True)

    def dual_side(self) -> bool:
        v = self.request("GET", "/fapi/v1/positionSide/dual", signed=True).get("dualSidePosition")
        return v is True or str(v).lower() == "true"

    def enable_dual_side(self) -> dict:
        return self.request("POST", "/fapi/v1/positionSide/dual", {"dualSidePosition": "true"}, signed=True)

    def set_margin_type(self, symbol: str, mt: str) -> None:
        try:
            self.request("POST", "/fapi/v1/marginType", {"symbol": symbol, "marginType": mt}, signed=True)
        except BinanceError as e:
            if e.code != -4046:
                raise

    def set_leverage(self, symbol: str, lev: int) -> dict:
        return self.request("POST", "/fapi/v1/leverage", {"symbol": symbol, "leverage": lev}, signed=True)

    def limit_gtx(self, symbol: str, side: str, position_side: str, qty: float, price: float, cid: str) -> dict:
        p = {"symbol": symbol, "side": side, "positionSide": position_side, "type": "LIMIT",
             "timeInForce": "GTX", "quantity": f"{qty:.3f}", "price": f"{price:.1f}",
             "newClientOrderId": cid, "newOrderRespType": "RESULT"}
        return self.request("POST", "/fapi/v1/order", p, signed=True)

    def stop_market(self, symbol: str, side: str, position_side: str, qty: float, stop_price: float, cid: str) -> dict:
        p = {"symbol": symbol, "side": side, "positionSide": position_side, "type": "STOP_MARKET",
             "stopPrice": f"{stop_price:.1f}", "quantity": f"{qty:.3f}", "workingType": "CONTRACT_PRICE",
             "newClientOrderId": cid, "newOrderRespType": "RESULT"}
        return self.request("POST", "/fapi/v1/order", p, signed=True)

    def market(self, symbol: str, side: str, position_side: str, qty: float, cid: str) -> dict:
        p = {"symbol": symbol, "side": side, "positionSide": position_side, "type": "MARKET",
             "quantity": f"{qty:.3f}", "newClientOrderId": cid, "newOrderRespType": "RESULT"}
        return self.request("POST", "/fapi/v1/order", p, signed=True)

    def query(self, symbol: str, order_id: int) -> dict:
        return self.request("GET", "/fapi/v1/order", {"symbol": symbol, "orderId": order_id}, signed=True)

    def query_cid(self, symbol: str, cid: str) -> dict:
        return self.request("GET", "/fapi/v1/order", {"symbol": symbol, "origClientOrderId": cid}, signed=True)

    def cancel(self, symbol: str, order_id: int) -> dict:
        return self.request("DELETE", "/fapi/v1/order", {"symbol": symbol, "orderId": order_id}, signed=True)

    def open_orders(self, symbol: str) -> list:
        return self.request("GET", "/fapi/v1/openOrders", {"symbol": symbol}, signed=True)

    def user_trades(self, symbol: str, order_id: int) -> list:
        return self.request("GET", "/fapi/v1/userTrades", {"symbol": symbol, "orderId": order_id}, signed=True)


# --------------------------------------------------------------------------- #
# Пачка одной стороны
# --------------------------------------------------------------------------- #
class SideBasket:
    def __init__(self, ps: str):
        self.ps = ps                      # LONG / SHORT
        self.entries: List[dict] = []     # {"qty", "price", "fee", "maker"}
        self.exits: List[dict] = []
        self.opened_ts: Optional[float] = None
        self.last_entry: Optional[float] = None
        self.level: Optional[float] = None        # уровень следующего входа
        self.entry_order: Optional[dict] = None   # активный ордер входа/добора
        self.exit_order: Optional[dict] = None    # активный ордер закрытия пачки
        self.closing = False
        self.exit_reason = ""
        self.market_pending_cid: Optional[str] = None
        self.last_entry_try = 0.0
        self.last_exit_try = 0.0

    # направление
    @property
    def sign(self) -> int:
        return 1 if self.ps == "LONG" else -1

    @property
    def open_side(self) -> str:
        return "BUY" if self.ps == "LONG" else "SELL"

    @property
    def close_side(self) -> str:
        return "SELL" if self.ps == "LONG" else "BUY"

    @property
    def qty_in(self) -> float:
        return round(sum(e["qty"] for e in self.entries), 6)

    @property
    def qty_out(self) -> float:
        return round(sum(e["qty"] for e in self.exits), 6)

    @property
    def qty_open(self) -> float:
        return round(self.qty_in - self.qty_out, 6)

    @property
    def count(self) -> int:
        return len(self.entries)

    @property
    def avg_entry(self) -> float:
        q = self.qty_in
        return sum(e["qty"] * e["price"] for e in self.entries) / q if q > 0 else 0.0

    @property
    def fees_in(self) -> float:
        return sum(e["fee"] for e in self.entries)

    def reset(self) -> None:
        self.entries, self.exits = [], []
        self.opened_ts = None
        self.last_entry = None
        self.closing = False
        self.exit_reason = ""

    def to_dict(self) -> dict:
        return {"ps": self.ps, "entries": self.entries, "exits": self.exits, "opened_ts": self.opened_ts,
                "last_entry": self.last_entry, "level": self.level}

    def load(self, d: dict) -> None:
        self.entries = list(d.get("entries") or [])
        self.exits = list(d.get("exits") or [])
        self.opened_ts = d.get("opened_ts")
        self.last_entry = d.get("last_entry")
        self.level = d.get("level")


# --------------------------------------------------------------------------- #
# Бот
# --------------------------------------------------------------------------- #
class HedgeFlipperKing:
    def __init__(self, a: argparse.Namespace, client):
        self.a = a
        self.c = client
        self.sym = a.symbol
        self.logs = a.log_dir
        os.makedirs(self.logs, exist_ok=True)
        self.state_path = os.path.join(self.logs, "flipperking_hedge_state.json")
        self.hb_path = os.path.join(self.logs, "heartbeat")
        self.tick_size = 0.1
        self.step_size = 0.001
        self.b: Dict[str, SideBasket] = {ps: SideBasket(ps) for ps in SIDES}
        self.max_per_side = a.max_positions_per_side
        self.running = True
        self.exit_code = 0
        self.realized = 0.0
        self.fees_total = 0.0
        self.bid = 0.0
        self.ask = 0.0
        self.last_sync = 0.0
        self.last_status = 0.0
        self.mismatch: Dict[str, int] = {ps: 0 for ps in SIDES}
        self.cid_seq = 0
        self.started = now_ts()
        self.maker_entry = a.entry_mode == "maker"
        self.entry_fee = a.maker_fee if self.maker_entry else a.taker_fee
        self.exit_fee = a.taker_fee if a.exit_mode == "market" else a.maker_fee

    # ---------------- утилиты ----------------
    def cid(self, ps: str, kind: str) -> str:
        self.cid_seq += 1
        return "%s-%s-%s-%d-%d" % (CID_PREFIX, ps[0], kind, int(now_ts()) % 100000000, self.cid_seq)

    def rp(self, p: float, up: bool) -> float:
        n = p / self.tick_size
        n = math.ceil(n - 1e-9) if up else math.floor(n + 1e-9)
        return round(n * self.tick_size, 8)

    def rq(self, q: float) -> float:
        return round(math.floor(q / self.step_size + 1e-9) * self.step_size, 6)

    def fee(self, qty: float, price: float, rate: float) -> float:
        return abs(qty) * price * rate

    def touch_heartbeat(self) -> None:
        try:
            with open(self.hb_path, "w") as f:
                f.write(str(now_ts()))
        except OSError:
            pass

    def close_price(self, ps: str) -> float:
        """Цена, по которой сторона закрывается: LONG продаётся по bid, SHORT покупается по ask."""
        return self.bid if ps == "LONG" else self.ask

    def floating_gross(self, b: SideBasket) -> float:
        if b.qty_open <= 0:
            return 0.0
        return b.sign * (self.close_price(b.ps) - b.avg_entry) * b.qty_open

    def basket_net(self, b: SideBasket) -> Optional[float]:
        """Чистый результат пачки при закрытии сейчас: реализованное по частичным выходам + плавающее
        минус комиссии входов, уже уплаченные комиссии выходов и ожидаемая комиссия выхода остатка."""
        if b.qty_in <= 0:
            return None
        gross_done = 0.0
        for x in b.exits:
            gross_done += b.sign * (x["price"] - b.avg_entry) * x["qty"]
        fees_out = sum(x["fee"] for x in b.exits)
        est_exit = self.fee(b.qty_open, self.close_price(b.ps), self.exit_fee) if b.qty_open > 0 else 0.0
        return gross_done + self.floating_gross(b) - b.fees_in - fees_out - est_exit

    def total_result(self) -> float:
        fl = 0.0
        for b in self.b.values():
            n = self.basket_net(b)
            if n is not None:
                fl += n
        return self.realized + fl

    # ---------------- состояние ----------------
    def load_state(self) -> None:
        try:
            with open(self.state_path, "r", encoding="utf-8") as f:
                s = json.load(f)
        except (OSError, ValueError):
            return
        if s.get("symbol") != self.sym:
            return
        for ps in SIDES:
            if ps in (s.get("sides") or {}):
                self.b[ps].load(s["sides"][ps])
        self.realized = float(s.get("realized_run", 0.0))
        self.fees_total = float(s.get("fees_run", 0.0))
        log.info("Загружено состояние: LONG %.3f, SHORT %.3f, результат запуска %.4f",
                 self.b["LONG"].qty_open, self.b["SHORT"].qty_open, self.realized)

    def save_state(self) -> None:
        s = {
            "updated": fmt_ts(), "updated_ts": now_ts(), "pid": os.getpid(), "version": VERSION,
            "symbol": self.sym, "base_url": getattr(self.c, "base_url", ""), "bid": self.bid, "ask": self.ask,
            "entry_mode": self.a.entry_mode, "grid_step": self.a.grid_step, "basket_tp": self.a.basket_tp,
            "max_drawdown": self.a.max_drawdown, "max_positions_per_side": self.max_per_side,
            "realized_run": round(self.realized, 6), "fees_run": round(self.fees_total, 6),
            "total_result": round(self.total_result(), 6),
            "sides": {},
        }
        for ps, b in self.b.items():
            d = b.to_dict()
            d.update({"count": b.count, "qty_open": b.qty_open, "avg_entry": round(b.avg_entry, 2),
                      "net": None if self.basket_net(b) is None else round(self.basket_net(b), 4),
                      "entry_order": (b.entry_order or {}).get("orderId"),
                      "exit_order": (b.exit_order or {}).get("orderId"), "closing": b.closing})
            s["sides"][ps] = d
        try:
            atomic_write_json(self.state_path, s)
        except OSError as e:
            log.warning("Не удалось сохранить состояние: %s", e)

    # ---------------- журналы ----------------
    def _append_csv(self, name: str, header: List[str], row: List) -> None:
        path = os.path.join(self.logs, name)
        new = not os.path.isfile(path)
        try:
            with open(path, "a", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                if new:
                    w.writerow(header)
                w.writerow(row)
        except OSError as e:
            log.warning("Не удалось записать %s: %s", name, e)

    def record_close(self, b: SideBasket, reason: str) -> None:
        qty = b.qty_out
        avg_exit = sum(x["qty"] * x["price"] for x in b.exits) / qty if qty > 0 else 0.0
        gross = sum(b.sign * (x["price"] - b.avg_entry) * x["qty"] for x in b.exits)
        fees = b.fees_in + sum(x["fee"] for x in b.exits)
        net = gross - fees
        self.realized += net
        self.fees_total += fees
        ts = now_ts()
        self._append_csv("baskets_hedge.csv",
                         ["close_time_utc5", "open_time_utc5", "position_side", "positions", "qty", "avg_entry",
                          "avg_exit", "gross", "fees", "net", "reason", "entry_mode", "realized_run"],
                         [fmt_ts(ts), fmt_ts(b.opened_ts) if b.opened_ts else "", b.ps, b.count, "%.3f" % b.qty_in,
                          "%.2f" % b.avg_entry, "%.2f" % avg_exit, "%.4f" % gross, "%.4f" % fees, "%.4f" % net,
                          reason, self.a.entry_mode, "%.4f" % self.realized])
        self.update_daily(ts, b, gross, fees, net, reason)
        log.info("ПАЧКА %s ЗАКРЫТА (%s): позиций %d, объём %.3f, вход %.2f, выход %.2f, gross %.4f, комиссии %.4f, "
                 "Net %.4f | результат запуска %.4f", b.ps, reason, b.count, b.qty_in, b.avg_entry, avg_exit,
                 gross, fees, net, self.realized)
        b.reset()
        b.level = None

    def update_daily(self, ts: float, b: SideBasket, gross: float, fees: float, net: float, reason: str) -> None:
        path = os.path.join(self.logs, "daily_stats_hedge.json")
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError):
            data = {"days": {}, "timezone": "UTC+5", "deposit_usd": self.a.deposit}
        d = data.setdefault("days", {}).setdefault(day_key(ts), {
            "baskets": 0, "plus": 0, "minus": 0, "long_baskets": 0, "short_baskets": 0,
            "gross": 0.0, "fees": 0.0, "net": 0.0, "drawdown_stops": 0})
        d["baskets"] += 1
        d["plus" if net >= 0 else "minus"] += 1
        d["long_baskets" if b.ps == "LONG" else "short_baskets"] += 1
        d["gross"] = round(d["gross"] + gross, 6)
        d["fees"] = round(d["fees"] + fees, 6)
        d["net"] = round(d["net"] + net, 6)
        if reason == "MAX_DRAWDOWN":
            d["drawdown_stops"] += 1
        data["updated"] = fmt_ts(ts)
        data["fee_model"] = {"maker": self.a.maker_fee, "taker": self.a.taker_fee}
        try:
            atomic_write_json(path, data)
        except OSError as e:
            log.warning("Не удалось записать daily_stats_hedge.json: %s", e)

    # ---------------- учёт исполнений ----------------
    def fill_info(self, o: dict, default_maker: bool) -> Tuple[float, float, float, bool]:
        """Возвращает (исполнено, средняя цена, комиссия, maker)."""
        ex = float(o.get("executedQty", 0) or 0)
        px = float(o.get("avgPrice", 0) or 0)
        if ex > 0 and px <= 0:
            cq = float(o.get("cumQuote", 0) or 0)
            px = cq / ex if cq > 0 else float(o.get("price", 0) or o.get("stopPrice", 0) or 0)
        fee, maker = None, default_maker
        if ex > 0 and o.get("orderId") is not None and hasattr(self.c, "user_trades"):
            try:
                tr = self.c.user_trades(self.sym, int(o["orderId"]))
                if tr:
                    q = sum(float(t["qty"]) for t in tr)
                    if q > 0:
                        px = sum(float(t["qty"]) * float(t["price"]) for t in tr) / q
                    comm = [t for t in tr if t.get("commissionAsset") in ("USDC", "USDT", None)]
                    if comm and len(comm) == len(tr):
                        fee = sum(float(t.get("commission", 0)) for t in tr)
                    maker = all(bool(t.get("maker")) for t in tr)
            except Exception as e:  # noqa: BLE001
                log.debug("userTrades недоступен: %s", e)
        if fee is None:
            fee = self.fee(ex, px, self.a.maker_fee if maker else self.a.taker_fee)
        return ex, px, fee, maker

    def account_entry_fill(self, b: SideBasket, o: dict, prev_exec: float) -> None:
        ex = float(o.get("executedQty", 0) or 0)
        if ex <= prev_exec + 1e-12:
            return
        total, px, fee_total, maker = self.fill_info(o, self.maker_entry)
        delta = ex - prev_exec
        fee = fee_total * (delta / total) if total > 0 else 0.0
        if b.qty_in <= 0:
            b.opened_ts = now_ts()
        b.entries.append({"qty": round(delta, 6), "price": px, "fee": fee, "maker": maker})
        b.last_entry = px
        b.level = px + b.sign * self.a.grid_step
        log.info("ВХОД %s исполнен: %.3f по %.2f (%s), позиций %d, средняя %.2f, следующий уровень %s",
                 b.ps, delta, px, "maker" if maker else "taker", b.count, b.avg_entry,
                 "%.1f" % b.level)

    def account_exit_fill(self, b: SideBasket, o: dict, prev_exec: float, maker_default: bool) -> None:
        ex = float(o.get("executedQty", 0) or 0)
        if ex <= prev_exec + 1e-12:
            return
        total, px, fee_total, maker = self.fill_info(o, maker_default)
        delta = ex - prev_exec
        fee = fee_total * (delta / total) if total > 0 else 0.0
        b.exits.append({"qty": round(delta, 6), "price": px, "fee": fee, "maker": maker})
        log.info("ВЫХОД %s исполнен: %.3f по %.2f (%s), осталось %.3f", b.ps, delta, px,
                 "maker" if maker else "taker", b.qty_open)

    def finish_if_closed(self, b: SideBasket) -> bool:
        if b.qty_in > 0 and b.qty_open <= 1e-9:
            self.record_close(b, b.exit_reason or "BASKET_TP")
            return True
        return False

    # ---------------- ордера ----------------
    def _store(self, o: dict, kind: str) -> dict:
        return {"orderId": o.get("orderId"), "clientOrderId": o.get("clientOrderId"), "kind": kind,
                "type": o.get("type"), "price": float(o.get("price", 0) or 0),
                "stopPrice": float(o.get("stopPrice", 0) or 0), "qty": float(o.get("origQty", 0) or 0),
                "exec": 0.0, "status": o.get("status"), "placed": now_ts()}  # учтённый объём, не биржевой

    def place_entry(self, b: SideBasket) -> None:
        if b.entry_order or b.closing or b.exit_order:
            return
        if b.count >= self.max_per_side:
            return
        qty = self.rq(self.a.lot)
        cid = self.cid(b.ps, "en")
        try:
            if self.maker_entry:
                price = self.bid if b.open_side == "BUY" else self.ask
                o = self.c.limit_gtx(self.sym, b.open_side, b.ps, qty, price, cid)
            else:
                o = self.c.stop_market(self.sym, b.open_side, b.ps, qty, b.level, cid)
        except BinanceError as e:
            if e.code in (-5022, -2019, -2010, -2021, -1013, -4164):
                log.info("Вход %s не поставлен: %s", b.ps, e)
            else:
                log.warning("Ошибка постановки входа %s: %s", b.ps, e)
            b.last_entry_try = now_ts()
            return
        except Exception as e:  # noqa: BLE001 — сеть: ордер мог уйти; проверим по clientOrderId
            log.warning("Сеть при постановке входа %s: %s", b.ps, e)
            o = self._recover_by_cid(cid)
            if o is None:
                b.last_entry_try = now_ts()
                return
        b.entry_order = self._store(o, "entry")
        log.info("ОРДЕР ВХОДА %s: id=%s %s %s цена=%s стоп=%s", b.ps, o.get("orderId"), b.open_side,
                 o.get("type"), o.get("price"), o.get("stopPrice"))
        if o.get("status") in FINAL_STATUSES:
            self.finalize_entry(b, o)

    def _recover_by_cid(self, cid: str) -> Optional[dict]:
        try:
            return self.c.query_cid(self.sym, cid)
        except Exception:  # noqa: BLE001
            return None

    def cancel_order(self, ref: dict) -> Optional[dict]:
        """Отменяет ордер и возвращает его итоговое состояние (или None, если узнать не удалось)."""
        oid = ref.get("orderId")
        try:
            self.c.cancel(self.sym, int(oid))
        except BinanceError as e:
            if e.code not in (-2011, -2013):
                log.warning("Отмена ордера %s: %s", oid, e)
        except Exception as e:  # noqa: BLE001
            log.warning("Сеть при отмене ордера %s: %s", oid, e)
        for _ in range(3):
            try:
                o = self.c.query(self.sym, int(oid))
                if o.get("status") in FINAL_STATUSES:
                    return o
            except BinanceError as e:
                if e.code == -2013:
                    return None
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.2)
        return None

    def finalize_entry(self, b: SideBasket, o: dict) -> None:
        self.account_entry_fill(b, o, b.entry_order["exec"] if b.entry_order else 0.0)
        b.entry_order = None

    def poll_entry(self, b: SideBasket) -> None:
        ref = b.entry_order
        if not ref:
            return
        try:
            o = self.c.query(self.sym, int(ref["orderId"]))
        except BinanceError as e:
            if e.code in (-2013,):
                log.warning("Ордер входа %s не найден на бирже", ref["orderId"])
                b.entry_order = None
            return
        except Exception as e:  # noqa: BLE001
            log.warning("Статус ордера входа: %s", e)
            return
        st = o.get("status")
        if st in FINAL_STATUSES:
            self.finalize_entry(b, o)
            return
        ex = float(o.get("executedQty", 0) or 0)
        if ex > ref["exec"] + 1e-12:
            self.account_entry_fill(b, o, ref["exec"])
            ref["exec"] = ex
        ref["status"] = st

    def cancel_entry(self, b: SideBasket) -> None:
        ref = b.entry_order
        if not ref:
            return
        o = self.cancel_order(ref)
        if o is None:
            # итог неизвестен — оставляем ссылку, проверим на следующем цикле
            return
        self.finalize_entry(b, o)

    # ---------------- уровни сетки ----------------
    def update_level(self, b: SideBasket) -> None:
        step = self.a.grid_step
        if b.qty_open <= 0:
            # сторона пуста: уровень держится на расстоянии шага от текущей цены и тянется за ней
            if b.ps == "LONG":
                tgt = self.rp(self.ask + step, True)
                b.level = tgt if b.level is None else min(b.level, tgt)
            else:
                tgt = self.rp(self.bid - step, False)
                b.level = tgt if b.level is None else max(b.level, tgt)
        else:
            base = b.last_entry if b.last_entry else b.avg_entry
            b.level = self.rp(base + b.sign * step, b.ps == "LONG")

    def level_reached(self, b: SideBasket) -> bool:
        if b.level is None:
            return False
        if b.ps == "LONG":
            return self.ask >= b.level - 1e-9
        return self.bid <= b.level + 1e-9

    def manage_entry(self, b: SideBasket) -> None:
        if b.closing or b.exit_order:
            if b.entry_order:
                self.cancel_entry(b)
            return
        self.update_level(b)
        if b.count >= self.max_per_side and b.qty_open > 0:
            if b.entry_order:
                self.cancel_entry(b)
            return
        if now_ts() - b.last_entry_try < self.a.retry_sec:
            return
        if self.maker_entry:
            if b.entry_order:
                ref = b.entry_order
                best = self.bid if b.open_side == "BUY" else self.ask
                if abs(best - ref["price"]) >= self.a.requote_dist - 1e-9 and now_ts() - ref["placed"] >= 1.0:
                    self.cancel_entry(b)
                return
            if self.level_reached(b):
                log.info("Уровень %s %.1f достигнут (bid %.1f ask %.1f) — ставлю Post-Only вход",
                         b.ps, b.level, self.bid, self.ask)
                self.place_entry(b)
        else:
            if b.entry_order:
                ref = b.entry_order
                if ref["status"] == "NEW" or ref["type"] == "STOP_MARKET":
                    if b.qty_open <= 0 and abs(ref["stopPrice"] - (b.level or 0)) >= self.a.requote_dist - 1e-9:
                        self.cancel_entry(b)   # тянем стоп-ордер за ценой
                        if not b.entry_order:
                            self.place_entry(b)
                return
            self.place_entry(b)

    # ---------------- закрытие пачки ----------------
    def start_close(self, b: SideBasket, reason: str) -> None:
        if not b.closing:
            n = self.basket_net(b)
            log.info("Закрываю пачку %s целиком (%s): позиций %d, объём %.3f, Net %.4f", b.ps, reason,
                     b.count, b.qty_open, n if n is not None else 0.0)
        b.closing = True
        b.exit_reason = reason
        if b.entry_order:
            self.cancel_entry(b)

    def manage_exit(self, b: SideBasket) -> None:
        if not b.closing:
            return
        if b.entry_order:
            self.cancel_entry(b)
            if b.entry_order:
                return
        if self.finish_if_closed(b):
            return
        if b.qty_open <= 0:
            return
        if b.exit_order:
            self.poll_exit(b)
            return
        if now_ts() - b.last_exit_try < 0.5:
            return
        b.last_exit_try = now_ts()
        qty = self.rq(b.qty_open)
        if qty <= 0:
            return
        market = self.a.exit_mode == "market" or b.exit_reason == "MAX_DRAWDOWN"
        cid = self.cid(b.ps, "ex")
        try:
            if market:
                o = self.c.market(self.sym, b.close_side, b.ps, qty, cid)
            else:
                price = self.ask if b.close_side == "SELL" else self.bid
                o = self.c.limit_gtx(self.sym, b.close_side, b.ps, qty, price, cid)
        except BinanceError as e:
            log.info("Закрытие %s не поставлено: %s", b.ps, e)
            return
        except Exception as e:  # noqa: BLE001
            log.warning("Сеть при закрытии %s: %s", b.ps, e)
            o = self._recover_by_cid(cid)
            if o is None:
                return
        b.exit_order = self._store(o, "exit")
        b.exit_order["market"] = market
        if o.get("status") in FINAL_STATUSES:
            self.finalize_exit(b, o)

    def finalize_exit(self, b: SideBasket, o: dict) -> None:
        ref = b.exit_order or {"exec": 0.0, "market": False}
        self.account_exit_fill(b, o, ref["exec"], not ref.get("market"))
        b.exit_order = None
        self.finish_if_closed(b)

    def poll_exit(self, b: SideBasket) -> None:
        ref = b.exit_order
        try:
            o = self.c.query(self.sym, int(ref["orderId"]))
        except BinanceError as e:
            if e.code == -2013:
                b.exit_order = None
            return
        except Exception as e:  # noqa: BLE001
            log.warning("Статус ордера закрытия: %s", e)
            return
        if o.get("status") in FINAL_STATUSES:
            self.finalize_exit(b, o)
            return
        ex = float(o.get("executedQty", 0) or 0)
        if ex > ref["exec"] + 1e-12:
            self.account_exit_fill(b, o, ref["exec"], not ref.get("market"))
            ref["exec"] = ex
        if not ref.get("market"):
            best = self.ask if b.close_side == "SELL" else self.bid
            if abs(best - ref["price"]) >= self.tick_size - 1e-9 and now_ts() - ref["placed"] >= 1.0:
                o2 = self.cancel_order(ref)
                if o2 is not None:
                    self.finalize_exit(b, o2)

    # ---------------- сверка с биржей ----------------
    def exchange_positions(self) -> Dict[str, Tuple[float, float]]:
        rows = self.c.position_risk()
        res = {ps: (0.0, 0.0) for ps in SIDES}
        for p in rows:
            if p.get("symbol") != self.sym:
                continue
            ps = p.get("positionSide")
            if ps in res:
                res[ps] = (abs(float(p.get("positionAmt", 0) or 0)), float(p.get("entryPrice", 0) or 0))
        return res

    def sync_with_exchange(self, reason: str = "периодическая проверка", force: bool = False) -> None:
        try:
            ex = self.exchange_positions()
        except Exception as e:  # noqa: BLE001
            log.warning("Сверка позиций не удалась: %s", e)
            return
        for ps in SIDES:
            b = self.b[ps]
            if (b.entry_order or b.exit_order) and not force:
                continue   # ордер в работе — дождёмся его итогового статуса
            exq, exp = ex[ps]
            diff = exq - b.qty_open
            if abs(diff) < self.step_size / 2:
                self.mismatch[ps] = 0
                continue
            self.mismatch[ps] += 1
            if self.mismatch[ps] < 2 and not force:
                continue   # подтверждаем расхождение повторной сверкой
            self.mismatch[ps] = 0
            log.warning("СВЕРКА (%s) %s: бот %.3f, биржа %.3f — принимаю позицию биржи", reason, ps, b.qty_open, exq)
            if exq <= 0:
                if b.qty_in > 0 and (b.qty_out > 0 or b.closing):
                    # закрытие исполнилось, но не было учтено
                    rest = b.qty_open
                    b.exits.append({"qty": rest, "price": self.close_price(ps), "fee": self.fee(rest, self.close_price(ps), self.exit_fee),
                                    "maker": self.exit_fee == self.a.maker_fee})
                    self.record_close(b, b.exit_reason or "SYNC_CLOSED")
                else:
                    b.reset()
                    b.level = None
            elif diff > 0:
                px = exp if exp > 0 else (self.ask if ps == "LONG" else self.bid)
                if b.qty_in <= 0:
                    b.opened_ts = now_ts()
                b.entries.append({"qty": round(diff, 6), "price": px, "fee": self.fee(diff, px, self.entry_fee),
                                  "maker": self.maker_entry})
                b.last_entry = px
            else:
                rest = -diff
                px = self.close_price(ps)
                b.exits.append({"qty": round(rest, 6), "price": px, "fee": self.fee(rest, px, self.exit_fee),
                                "maker": self.exit_fee == self.a.maker_fee})
                self.finish_if_closed(b)

    # ---------------- старт ----------------
    def startup(self) -> None:
        self.load_state()
        try:
            oo = self.c.open_orders(self.sym)
        except Exception as e:  # noqa: BLE001
            log.warning("Не удалось получить открытые ордера: %s", e)
            oo = []
        for o in oo:
            if str(o.get("clientOrderId", "")).startswith(CID_PREFIX):
                log.info("Снимаю свой старый ордер %s (%s %s)", o.get("orderId"), o.get("side"), o.get("positionSide"))
                try:
                    self.c.cancel(self.sym, int(o["orderId"]))
                except Exception as e:  # noqa: BLE001
                    log.warning("Отмена старого ордера: %s", e)
            else:
                log.info("Чужой ордер %s (%s %s) не трогаю", o.get("orderId"), o.get("side"), o.get("positionSide"))
        self.bid, self.ask = self.c.book(self.sym)
        self.sync_with_exchange("старт", force=True)

    # ---------------- основной шаг ----------------
    def step(self) -> None:
        self.bid, self.ask = self.c.book(self.sym)
        for b in self.b.values():
            self.poll_entry(b)
        if now_ts() - self.last_sync >= self.a.sync_sec:
            self.last_sync = now_ts()
            self.sync_with_exchange()
        # мягкая защита депозита
        if self.a.max_drawdown < 0 and self.total_result() <= self.a.max_drawdown:
            log.error("ЗАЩИТА ДЕПОЗИТА: суммарный результат %.4f <= %.2f — закрываю обе стороны рынком и останавливаюсь",
                      self.total_result(), self.a.max_drawdown)
            for b in self.b.values():
                if b.entry_order:
                    self.cancel_entry(b)
                if b.qty_open > 0:
                    if b.exit_order and not b.exit_order.get("market"):
                        o2 = self.cancel_order(b.exit_order)
                        if o2 is not None:
                            self.finalize_exit(b, o2)
                    self.start_close(b, "MAX_DRAWDOWN")
            self.drawdown_hit = True
        for ps in SIDES:
            b = self.b[ps]
            if not b.closing and b.qty_open > 0 and not b.exit_order:
                n = self.basket_net(b)
                if n is not None and n >= self.a.basket_tp - 1e-9:
                    self.start_close(b, "BASKET_TP")
            if b.closing:
                self.manage_exit(b)
            else:
                self.manage_entry(b)
        if getattr(self, "drawdown_hit", False):
            for b in self.b.values():
                if b.closing:
                    b.exit_reason = "MAX_DRAWDOWN"
                    self.manage_exit(b)
            if all(b.qty_open <= 0 and not b.entry_order and not b.exit_order for b in self.b.values()):
                log.error("Защита депозита выполнена, бот остановлен.")
                self.running = False
                self.exit_code = 7
        if now_ts() - self.last_status >= self.a.status_interval:
            self.last_status = now_ts()
            self.log_status()
        self.save_state()

    def log_status(self) -> None:
        parts = []
        for ps in SIDES:
            b = self.b[ps]
            n = self.basket_net(b)
            parts.append("%s: поз.%d объём %.3f ср.%.2f Net %s уровень %s ордер %s%s" % (
                ps, b.count, b.qty_open, b.avg_entry, "—" if n is None else "%.4f" % n,
                "—" if b.level is None else "%.1f" % b.level,
                (b.entry_order or b.exit_order or {}).get("orderId", "нет"), " ЗАКРЫТИЕ" if b.closing else ""))
        log.info("СТАТУС bid=%.1f ask=%.1f | %s | результат запуска %.4f", self.bid, self.ask, " | ".join(parts),
                 self.total_result())

    def shutdown(self) -> None:
        for b in self.b.values():
            for ref_name in ("entry_order", "exit_order"):
                ref = getattr(b, ref_name)
                if ref:
                    o = self.cancel_order(ref)
                    if o is not None:
                        if ref_name == "entry_order":
                            self.finalize_entry(b, o)
                        else:
                            self.finalize_exit(b, o)
        self.save_state()
        log.info("Бот остановлен. LONG %.3f, SHORT %.3f (позиции остаются на бирже), результат запуска %.4f",
                 self.b["LONG"].qty_open, self.b["SHORT"].qty_open, self.realized)

    def run(self) -> None:
        end = self.started + self.a.duration if self.a.duration > 0 else None
        while self.running:
            if end and now_ts() >= end:
                log.info("Истекло время работы --duration")
                break
            try:
                self.step()
            except Exception as e:  # noqa: BLE001
                log.warning("Ошибка цикла: %s: %s", type(e).__name__, e)
            time.sleep(self.a.poll_interval)
        self.shutdown()


# --------------------------------------------------------------------------- #
# Hedge Mode
# --------------------------------------------------------------------------- #
def ensure_hedge_mode(client, symbol: str) -> Tuple[bool, str]:
    """Проверяет и при необходимости включает Hedge Mode. Возвращает (ok, сообщение)."""
    if client.dual_side():
        return True, "Hedge Mode уже включён (dualSidePosition=true)"
    try:
        open_pos = [p for p in client.position_risk() if abs(float(p.get("positionAmt", 0) or 0)) > 0]
    except Exception:  # noqa: BLE001
        open_pos = []
    descr = ", ".join("%s %s %s" % (p.get("symbol"), p.get("positionSide", "BOTH"), p.get("positionAmt")) for p in open_pos)
    try:
        client.enable_dual_side()
    except BinanceError as e:
        if e.code == -4059:
            return True, "Hedge Mode уже включён"
        if e.code in (-4068, -4067):
            return False, ("Нельзя включить Hedge Mode: на фьючерсном счёте есть открытые позиции или ордера "
                           "(биржа: %s, code=%s). Открытые позиции на счёте: %s. Переключение One-Way -> Hedge "
                           "возможно только когда на всём фьючерсном счёте нет открытых позиций и ордеров. "
                           "Бот ничего не закрывал." % (e.msg, e.code, descr or "нет данных"))
        return False, "Ошибка включения Hedge Mode: %s" % e
    if client.dual_side():
        return True, "Hedge Mode включён (dualSidePosition=true)"
    return False, "Hedge Mode не включился после запроса"


# --------------------------------------------------------------------------- #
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
    p = argparse.ArgumentParser(description="FLIPPER KING EA (Hedge, две стороны) — Binance Futures Demo BTCUSDC")
    p.add_argument("--symbol", default=env_default("FK_SYMBOL", "BTCUSDC"))
    p.add_argument("--base-url", default=env_default("FK_BASE_URL", "https://demo-fapi.binance.com"), choices=list(ALLOWED_BASES))
    p.add_argument("--lot", type=float, default=float(env_default("FK_LOT", 0.01)))
    p.add_argument("--grid-step", type=float, default=float(env_default("FK_GRID_STEP", 15.0)), help="шаг сетки, $")
    p.add_argument("--entry-mode", choices=["maker", "stop"], default=env_default("FK_ENTRY_MODE", "maker"))
    p.add_argument("--exit-mode", choices=["maker", "market"], default=env_default("FK_EXIT_MODE", "maker"))
    p.add_argument("--basket-tp", type=float, default=float(env_default("FK_BASKET_TP", 0.15)),
                   help="закрыть сторону целиком при Net >= $, $")
    p.add_argument("--max-positions-per-side", type=int, default=int(env_default("FK_MAX_POS_PER_SIDE", 0)),
                   help="0 = авто от депозита и плеча")
    p.add_argument("--max-drawdown", type=float, default=float(env_default("FK_MAX_DRAWDOWN", -25.0)),
                   help="мягкая защита депозита, $ (отрицательное; 0 = выкл.)")
    p.add_argument("--deposit", type=float, default=float(env_default("FK_DEPOSIT", 100.0)))
    p.add_argument("--leverage", type=int, default=int(env_default("FK_LEVERAGE", 20)))
    p.add_argument("--margin-type", default="ISOLATED", choices=["ISOLATED", "CROSSED"])
    p.add_argument("--margin-reserve", type=float, default=float(env_default("FK_MARGIN_RESERVE", 1.0)),
                   help="доля депозита под маржу обеих сторон")
    p.add_argument("--maker-fee", type=float, default=float(env_default("FK_MAKER_FEE", 0.00018)))
    p.add_argument("--taker-fee", type=float, default=float(env_default("FK_TAKER_FEE", 0.00045)))
    p.add_argument("--requote-dist", type=float, default=float(env_default("FK_REQUOTE_DIST", 1.0)))
    p.add_argument("--retry-sec", type=float, default=2.0)
    p.add_argument("--sync-sec", type=float, default=5.0)
    p.add_argument("--poll-interval", type=float, default=0.5)
    p.add_argument("--status-interval", type=float, default=30.0)
    p.add_argument("--duration", type=float, default=0.0)
    p.add_argument("--log-dir", default=os.path.join(HERE, "logs"))
    p.add_argument("--env-file", action="append", default=[os.path.join(HERE, ".env.testnet"), os.path.join(HERE, ".env")])
    p.add_argument("--check", action="store_true", help="проверить символ, ключи, аккаунт и Hedge Mode; ордера не ставить")
    p.add_argument("--no-enable-hedge", action="store_true", help="не пытаться включать Hedge Mode, только проверить")
    return p


def compute_max_per_side(a, price: float) -> int:
    margin_per_pos = a.lot * price / max(1, a.leverage)
    total = int(a.deposit * a.margin_reserve // margin_per_pos) if margin_per_pos > 0 else 1
    auto = max(1, total // 2)
    if a.max_positions_per_side and a.max_positions_per_side > 0:
        if a.max_positions_per_side > auto:
            log.warning("Лимит %d на сторону больше допустимого по марже (%d на сторону при %d всего) — уменьшаю до %d",
                        a.max_positions_per_side, auto, total, auto)
            return auto
        return a.max_positions_per_side
    log.info("Лимит позиций авто: маржа на %.3f BTC ≈ $%.2f, всего по марже %d, на сторону %d",
             a.lot, margin_per_pos, total, auto)
    return auto


def main(argv=None) -> int:
    a = build_parser().parse_args(argv)
    if a.symbol != "BTCUSDC":
        sys.stderr.write("Разрешён только символ BTCUSDC (BTCUSDT не трогаем).\n")
        return 6
    if a.base_url.rstrip("/") not in ALLOWED_BASES:
        sys.stderr.write("Разрешены только демо-эндпоинты.\n")
        return 6
    if a.max_drawdown > 0:
        a.max_drawdown = -a.max_drawdown
    os.makedirs(a.log_dir, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.StreamHandler(sys.stdout),
                                  logging.FileHandler(os.path.join(a.log_dir, "flipperking_hedge.log"), encoding="utf-8")])
    logging.Formatter.converter = lambda *args: datetime.now(TZ5).timetuple()
    key, sec = get_keys(a)
    client = DemoClient(key, sec, a.base_url)
    hb_path = os.path.join(a.log_dir, "heartbeat")
    hb_stop = threading.Event()

    def _hb_loop():
        while not hb_stop.is_set():
            try:
                with open(hb_path, "w") as f:
                    f.write(str(now_ts()))
            except OSError:
                pass
            hb_stop.wait(5.0)
    threading.Thread(target=_hb_loop, name="heartbeat", daemon=True).start()

    def _retry(fn, what, tries=30):
        for i in range(tries):
            try:
                return fn()
            except BinanceError:
                raise
            except Exception as e:  # noqa: BLE001
                log.warning("Сеть при старте (%s), попытка %d: %s", what, i + 1, e)
                time.sleep(min(10.0, 1.0 + i * 0.5))
        raise RuntimeError("Старт: сеть недоступна (%s)" % what)

    try:
        sym_info = _retry(lambda: client.exchange_symbol(a.symbol), "exchangeInfo")
        bid, ask = _retry(lambda: client.book(a.symbol), "bookTicker")
    except Exception as e:  # noqa: BLE001
        log.error("Старт не удался: %s", e)
        return 1
    log.info("FLIPPER KING EA hedge %s: символ %s на %s, статус %s; bid %.1f ask %.1f (спред %.1f); режим входа %s, "
             "шаг %.1f, TP пачки %.2f, защита %.2f", VERSION, a.symbol, a.base_url, sym_info.get("status"), bid, ask,
             ask - bid, a.entry_mode, a.grid_step, a.basket_tp, a.max_drawdown)
    if not key or not sec:
        log.error("Нет ключей BINANCE_TESTNET_API_KEY / BINANCE_TESTNET_API_SECRET — бот не запускается.")
        return 3
    try:
        _retry(client.sync_time, "time")
        acc = _retry(client.account, "account")
    except BinanceError as e:
        log.error("Подписанный запрос отклонён: %s", e)
        return 4
    except Exception as e:  # noqa: BLE001
        log.error("Старт не удался: %s", e)
        return 1
    assets = {x["asset"]: float(x.get("walletBalance", 0)) for x in acc.get("assets", [])}
    log.info("Аккаунт демо доступен: canTrade=%s, баланс USDC=%.4f, USDT=%.4f", acc.get("canTrade"),
             assets.get("USDC", 0.0), assets.get("USDT", 0.0))

    if a.no_enable_hedge or a.check:
        try:
            dual = _retry(client.dual_side, "dualSide")
        except Exception as e:  # noqa: BLE001
            log.error("Проверка Hedge Mode: %s", e)
            return 1
        if a.check:
            try:
                rows = client.position_risk()
                opened = ["%s %s %s" % (p.get("symbol"), p.get("positionSide"), p.get("positionAmt"))
                          for p in rows if abs(float(p.get("positionAmt", 0) or 0)) > 0]
                log.info("Проверка: Hedge Mode=%s; открытые позиции на счёте: %s", dual, ", ".join(opened) or "нет")
            except Exception as e:  # noqa: BLE001
                log.warning("Проверка позиций: %s", e)
            return 0
        if not dual:
            log.error("Hedge Mode выключен, а включение запрещено (--no-enable-hedge).")
            return EXIT_HEDGE_BLOCKED
    else:
        try:
            ok, msg = ensure_hedge_mode(client, a.symbol)
        except Exception as e:  # noqa: BLE001
            log.error("Проверка Hedge Mode не удалась: %s", e)
            return 1
        (log.info if ok else log.error)(msg)
        if not ok:
            return EXIT_HEDGE_BLOCKED

    try:
        _retry(lambda: client.set_margin_type(a.symbol, a.margin_type), "marginType")
        lev = _retry(lambda: client.set_leverage(a.symbol, a.leverage), "leverage")
        log.info("Маржа %s, плечо %s", a.margin_type, lev.get("leverage"))
    except Exception as e:  # noqa: BLE001
        log.warning("Маржа/плечо не изменены: %s", e)

    bot = HedgeFlipperKing(a, client)
    filters = {f["filterType"]: f for f in sym_info.get("filters", [])}
    bot.tick_size = float(filters.get("PRICE_FILTER", {}).get("tickSize", 0.1))
    bot.step_size = float(filters.get("LOT_SIZE", {}).get("stepSize", 0.001))
    bot.max_per_side = compute_max_per_side(a, ask)

    def stop(*_):
        log.info("Получен сигнал остановки")
        bot.running = False
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    bot.startup()
    log.info("СТАРТ FLIPPER KING EA hedge %s pid=%d в %s UTC+5, лимит на сторону %d", a.symbol, os.getpid(),
             fmt_ts(), bot.max_per_side)
    bot.run()
    hb_stop.set()
    return bot.exit_code


if __name__ == "__main__":
    sys.exit(main())
