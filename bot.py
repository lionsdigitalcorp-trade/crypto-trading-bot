"""
Geo-Macro Crypto Bot

What this file includes:
- Binance Spot REST + WebSocket market data integration
- TradingView webhook receiver (FastAPI)
- Geopolitical risk scoring hook
- Technical signal engine (EMA / RSI / breakout / volatility filter)
- Risk manager with max-risk-per-trade sizing
- Paper trading mode by default
- Live order execution scaffolding for Binance Spot
- JSONL trade/event logging

Important:
- Default mode is PAPER only.
- Test carefully on Binance testnet or paper mode before any live use.
- This bot is designed as an extensible production-style starter, not a guarantee of profits.

References used while designing this structure:
- Binance Spot REST base endpoints and API docs.
- Binance Spot WebSocket streams.
- Binance symbol filters such as LOT_SIZE and MIN_NOTIONAL.
- TradingView webhook alert behavior.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import signal
import time
from dotenv import load_dotenv
load_dotenv()
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlencode

import httpx
import pandas as pd
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import uvicorn
import websockets


# ============================================================
# Configuration
# ============================================================


class Settings(BaseModel):
    # Operating mode
    paper_mode: bool = Field(default=os.getenv("PAPER_MODE", "true").lower() == "true")

    # Binance credentials
    binance_api_key: str = Field(default=os.getenv("BINANCE_API_KEY", ""))
    binance_api_secret: str = Field(default=os.getenv("BINANCE_API_SECRET", ""))

    # Binance endpoints (Spot)
    binance_rest_base: str = Field(default=os.getenv("BINANCE_REST_BASE", "https://api.binance.com"))
    binance_ws_base: str = Field(default=os.getenv("BINANCE_WS_BASE", "wss://stream.binance.com:9443/ws"))

    # Server
    host: str = Field(default=os.getenv("HOST", "0.0.0.0"))
    port: int = Field(default=int(os.getenv("PORT", "8000")))
    webhook_secret: str = Field(default=os.getenv("WEBHOOK_SECRET", "change-me"))

    # Trading parameters
    symbols: List[str] = Field(default_factory=lambda: os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,LINKUSDT").split(","))
    timeframe: str = Field(default=os.getenv("TIMEFRAME", "15m"))
    ema_fast: int = Field(default=int(os.getenv("EMA_FAST", "20")))
    ema_slow: int = Field(default=int(os.getenv("EMA_SLOW", "50")))
    rsi_period: int = Field(default=int(os.getenv("RSI_PERIOD", "14")))
    breakout_lookback: int = Field(default=int(os.getenv("BREAKOUT_LOOKBACK", "20")))
    atr_period: int = Field(default=int(os.getenv("ATR_PERIOD", "14")))
    atr_stop_mult: float = Field(default=float(os.getenv("ATR_STOP_MULT", "2.0")))

    # Risk controls
    account_equity_usdt: float = Field(default=float(os.getenv("ACCOUNT_EQUITY_USDT", "10000")))
    max_risk_per_trade: float = Field(default=float(os.getenv("MAX_RISK_PER_TRADE", "0.01")))  # 1%
    max_open_positions: int = Field(default=int(os.getenv("MAX_OPEN_POSITIONS", "1")))
    daily_loss_limit_pct: float = Field(default=float(os.getenv("DAILY_LOSS_LIMIT_PCT", "0.02")))  # 2%
    max_symbol_allocation_pct: float = Field(default=float(os.getenv("MAX_SYMBOL_ALLOCATION_PCT", "0.20")))
    max_trades_per_day: int = Field(default=int(os.getenv("MAX_TRADES_PER_DAY", "3")))
    cooldown_minutes: int = Field(default=int(os.getenv("COOLDOWN_MINUTES", "60")))

    # Intraday session filter (Mexico City time by default)
    trading_start_hour_local: int = Field(default=int(os.getenv("TRADING_START_HOUR_LOCAL", "8")))
    trading_end_hour_local: int = Field(default=int(os.getenv("TRADING_END_HOUR_LOCAL", "13")))
    local_utc_offset_hours: int = Field(default=int(os.getenv("LOCAL_UTC_OFFSET_HOURS", "-6")))
    close_positions_end_of_session: bool = Field(default=os.getenv("CLOSE_POSITIONS_END_OF_SESSION", "false").lower() == "true")

    # Strategy behavior
    require_geopolitical_confirmation: bool = Field(default=os.getenv("REQUIRE_GEO_CONFIRM", "true").lower() == "true")
    geo_risk_threshold: float = Field(default=float(os.getenv("GEO_RISK_THRESHOLD", "0.60")))
    long_only: bool = Field(default=os.getenv("LONG_ONLY", "true").lower() == "true")

    # Logging
    data_dir: str = Field(default=os.getenv("DATA_DIR", "./data"))
    log_level: str = Field(default=os.getenv("LOG_LEVEL", "INFO"))


SETTINGS = Settings()
Path(SETTINGS.data_dir).mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=getattr(logging, SETTINGS.log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("geo_bot")


# ============================================================
# Models
# ============================================================


@dataclass
class Candle:
    open_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    close_time: int


@dataclass
class Position:
    symbol: str
    side: str
    qty: float
    entry_price: float
    stop_price: float
    take_profit_price: float
    opened_at: str
    mode: str = "paper"


@dataclass
class Signal:
    symbol: str
    side: str
    strength: float
    reason: str
    entry: float
    stop: float
    take_profit: float
    ts: str


@dataclass
class TradeRecord:
    symbol: str
    side: str
    qty: float
    entry_price: float
    exit_price: Optional[float]
    pnl: Optional[float]
    opened_at: str
    closed_at: Optional[str]
    mode: str
    reason: str


class TradingViewPayload(BaseModel):
    secret: str
    symbol: str
    side: str
    price: Optional[float] = None
    timeframe: Optional[str] = None
    meta: Dict[str, Any] = Field(default_factory=dict)


class GeoEvent(BaseModel):
    secret: str
    source: str
    title: str
    severity: float = Field(ge=0.0, le=1.0)
    direction: str = Field(description="risk_on or risk_off")
    tags: List[str] = Field(default_factory=list)
    details: Dict[str, Any] = Field(default_factory=dict)


# ============================================================
# Utility helpers
# ============================================================


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def jsonl_append(path: str, payload: Dict[str, Any]) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")


def round_step(value: float, step: float) -> float:
    if step <= 0:
        return value
    return math.floor(value / step) * step


def compute_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, pd.NA)
    return 100 - (100 / (1 + rs))


def compute_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    prev_close = df["close"].shift(1)
    tr = pd.concat(
        [
            (df["high"] - df["low"]),
            (df["high"] - prev_close).abs(),
            (df["low"] - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return tr.rolling(period).mean()


# ============================================================
# Binance client
# ============================================================


class BinanceSpotClient:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.key = settings.binance_api_key
        self.secret = settings.binance_api_secret.encode("utf-8") if settings.binance_api_secret else b""
        self.rest_base = settings.binance_rest_base.rstrip("/")
        self.ws_base = settings.binance_ws_base.rstrip("/")
        self.http = httpx.AsyncClient(timeout=20.0)
        self.exchange_info_cache: Dict[str, Any] = {}

    async def close(self) -> None:
        await self.http.aclose()

    def _sign(self, params: Dict[str, Any]) -> str:
        query = urlencode(params, doseq=True)
        return hmac.new(self.secret, query.encode("utf-8"), hashlib.sha256).hexdigest()

    async def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        signed: bool = False,
    ) -> Dict[str, Any]:
        params = params or {}
        headers = {"X-MBX-APIKEY": self.key} if self.key else {}
        if signed:
            params["timestamp"] = int(time.time() * 1000)
            params["recvWindow"] = 5000
            params["signature"] = self._sign(params)
        url = f"{self.rest_base}{path}"
        response = await self.http.request(method, url, params=params, headers=headers)
        response.raise_for_status()
        return response.json()

    async def get_exchange_info(self, symbol: str) -> Dict[str, Any]:
        if symbol in self.exchange_info_cache:
            return self.exchange_info_cache[symbol]
        payload = await self._request("GET", "/api/v3/exchangeInfo", {"symbol": symbol})
        info = payload["symbols"][0]
        self.exchange_info_cache[symbol] = info
        return info

    async def get_klines(self, symbol: str, interval: str, limit: int = 250) -> List[Candle]:
        rows = await self._request(
            "GET",
            "/api/v3/klines",
            {"symbol": symbol, "interval": interval, "limit": limit},
        )
        candles = []
        for row in rows:
            candles.append(
                Candle(
                    open_time=row[0],
                    open=float(row[1]),
                    high=float(row[2]),
                    low=float(row[3]),
                    close=float(row[4]),
                    volume=float(row[5]),
                    close_time=row[6],
                )
            )
        return candles

    async def get_last_price(self, symbol: str) -> float:
        payload = await self._request("GET", "/api/v3/ticker/price", {"symbol": symbol})
        return float(payload["price"])

    async def create_market_order(self, symbol: str, side: str, quantity: float) -> Dict[str, Any]:
        return await self._request(
            "POST",
            "/api/v3/order",
            {
                "symbol": symbol,
                "side": side.upper(),
                "type": "MARKET",
                "quantity": f"{quantity:.8f}",
            },
            signed=True,
        )

    async def stream_klines(self, symbol: str, interval: str):
        stream_name = f"{symbol.lower()}@kline_{interval}"
        url = f"{self.ws_base}/{stream_name}"
        async for ws in websockets.connect(url, ping_interval=20, ping_timeout=20):
            try:
                async for message in ws:
                    payload = json.loads(message)
                    k = payload.get("k", {})
                    yield Candle(
                        open_time=int(k.get("t", 0)),
                        open=float(k.get("o", 0)),
                        high=float(k.get("h", 0)),
                        low=float(k.get("l", 0)),
                        close=float(k.get("c", 0)),
                        volume=float(k.get("v", 0)),
                        close_time=int(k.get("T", 0)),
                    ), bool(k.get("x", False))
            except Exception as exc:
                logger.warning("WebSocket reconnect for %s due to %s", symbol, exc)
                await asyncio.sleep(2)
                continue


# ============================================================
# State and portfolio
# ============================================================


class Portfolio:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.positions: Dict[str, Position] = {}
        self.realized_pnl_today: float = 0.0
        self.last_day = datetime.now(timezone.utc).date()
        self.trades_opened_today: int = 0
        self.last_opened_at_by_symbol: Dict[str, datetime] = {}

    def _roll_day(self) -> None:
        today = datetime.now(timezone.utc).date()
        if today != self.last_day:
            self.realized_pnl_today = 0.0
            self.trades_opened_today = 0
            self.last_opened_at_by_symbol = {}
            self.last_day = today

    def is_within_trading_session(self) -> bool:
        now_utc = datetime.now(timezone.utc)
        local_hour = (now_utc.hour + self.settings.local_utc_offset_hours) % 24
        return self.settings.trading_start_hour_local <= local_hour < self.settings.trading_end_hour_local

    def can_open_new_position(self, symbol: Optional[str] = None) -> bool:
        self._roll_day()
        daily_limit = self.settings.account_equity_usdt * self.settings.daily_loss_limit_pct
        if self.realized_pnl_today <= -daily_limit:
            logger.warning("Daily loss limit reached: %.2f", self.realized_pnl_today)
            return False
        if len(self.positions) >= self.settings.max_open_positions:
            return False
        if self.trades_opened_today >= self.settings.max_trades_per_day:
            logger.info("Max trades per day reached: %d", self.trades_opened_today)
            return False
        if not self.is_within_trading_session():
            logger.info("Outside allowed trading session")
            return False
        if symbol:
            last_opened = self.last_opened_at_by_symbol.get(symbol)
            if last_opened is not None:
                minutes_since = (datetime.now(timezone.utc) - last_opened).total_seconds() / 60.0
                if minutes_since < self.settings.cooldown_minutes:
                    logger.info("Cooldown active for %s: %.1f minutes since last trade", symbol, minutes_since)
                    return False
        return True

    def add_position(self, position: Position) -> None:
        self._roll_day()
        self.positions[position.symbol] = position
        self.trades_opened_today += 1
        self.last_opened_at_by_symbol[position.symbol] = datetime.now(timezone.utc)

    def get_position(self, symbol: str) -> Optional[Position]:
        return self.positions.get(symbol)

    def close_position(self, symbol: str, exit_price: float, reason: str) -> Optional[TradeRecord]:
        pos = self.positions.pop(symbol, None)
        if not pos:
            return None
        pnl = (exit_price - pos.entry_price) * pos.qty if pos.side == "BUY" else (pos.entry_price - exit_price) * pos.qty
        self.realized_pnl_today += pnl
        trade = TradeRecord(
            symbol=pos.symbol,
            side=pos.side,
            qty=pos.qty,
            entry_price=pos.entry_price,
            exit_price=exit_price,
            pnl=pnl,
            opened_at=pos.opened_at,
            closed_at=utc_now(),
            mode=pos.mode,
            reason=reason,
        )
        return trade


class GeoRiskState:
    def __init__(self):
        self.severity: float = 0.0
        self.direction: str = "neutral"
        self.last_update: Optional[str] = None
        self.last_title: Optional[str] = None

    def update(self, severity: float, direction: str, title: str) -> None:
        self.severity = severity
        self.direction = direction
        self.last_update = utc_now()
        self.last_title = title

    def confirm_long(self) -> bool:
        if not SETTINGS.require_geopolitical_confirmation:
            return True
        # In this strategy, risk_off and high severity favors BTC / large-cap crypto only.
        return self.direction in {"risk_off", "neutral"} and self.severity >= SETTINGS.geo_risk_threshold


# ============================================================
# Strategy engine
# ============================================================


class StrategyEngine:
    def __init__(self, settings: Settings):
        self.settings = settings

    def build_dataframe(self, candles: List[Candle]) -> pd.DataFrame:
        df = pd.DataFrame([asdict(c) for c in candles])
        df["ema_fast"] = df["close"].ewm(span=self.settings.ema_fast, adjust=False).mean()
        df["ema_slow"] = df["close"].ewm(span=self.settings.ema_slow, adjust=False).mean()
        df["rsi"] = compute_rsi(df["close"], self.settings.rsi_period)
        df["atr"] = compute_atr(df, self.settings.atr_period)
        df["breakout_high"] = df["high"].rolling(self.settings.breakout_lookback).max().shift(1)
        df["vol_ma"] = df["volume"].rolling(20).mean()
        return df

    def generate_signal(self, symbol: str, df: pd.DataFrame, geo: GeoRiskState) -> Optional[Signal]:
        if len(df) < max(self.settings.ema_slow, 50) + 5:
            return None
        row = df.iloc[-1]
        prev = df.iloc[-2]
        close = float(row["close"])
        atr = float(row["atr"]) if pd.notna(row["atr"]) else 0.0
        breakout_level = float(row["breakout_high"]) if pd.notna(row["breakout_high"]) else float("inf")

        trend_ok = row["ema_fast"] > row["ema_slow"]
        rsi_ok = row["rsi"] > 55
        breakout_ok = close > breakout_level
        volume_ok = row["volume"] > row["vol_ma"]
        vol_not_excessive = atr / close < 0.05 if close > 0 else False
        geo_ok = geo.confirm_long() if symbol in {"BTCUSDT", "ETHUSDT"} else True

        rsi_not_overbought = row["rsi"] < 70
        strength = sum(bool(x) for x in [trend_ok, rsi_ok, rsi_not_overbought, breakout_ok, volume_ok, vol_not_excessive, geo_ok]) / 7.0

        if all([trend_ok, rsi_ok, rsi_not_overbought, breakout_ok, volume_ok, vol_not_excessive, geo_ok]):
            stop = close - self.settings.atr_stop_mult * atr
            tp = close + (close - stop) * 2.0
            return Signal(
                symbol=symbol,
                side="BUY",
                strength=round(strength, 3),
                reason=(
                    f"trend={trend_ok}, rsi={row['rsi']:.2f}, breakout>{breakout_level:.4f}, "
                    f"volume={row['volume']:.2f}>{row['vol_ma']:.2f}, rsi_not_overbought={rsi_not_overbought}, geo_ok={geo_ok}"
                ),
                entry=close,
                stop=stop,
                take_profit=tp,
                ts=utc_now(),
            )

        # Exit signal for open positions
        lost_trend = row["ema_fast"] < row["ema_slow"]
        lost_momentum = row["rsi"] < 45
        failed_breakout = close < prev["low"]
        if any([lost_trend, lost_momentum, failed_breakout]):
            return Signal(
                symbol=symbol,
                side="SELL",
                strength=0.5,
                reason=(
                    f"exit: lost_trend={lost_trend}, lost_momentum={lost_momentum}, failed_breakout={failed_breakout}"
                ),
                entry=close,
                stop=close,
                take_profit=close,
                ts=utc_now(),
            )

        return None


# ============================================================
# Risk manager
# ============================================================


class RiskManager:
    def __init__(self, settings: Settings, client: BinanceSpotClient):
        self.settings = settings
        self.client = client

    async def _get_symbol_filters(self, symbol: str) -> Tuple[float, float, float]:
        info = await self.client.get_exchange_info(symbol)
        lot_step = 0.0
        min_qty = 0.0
        min_notional = 0.0
        for f in info["filters"]:
            if f["filterType"] == "LOT_SIZE":
                lot_step = float(f["stepSize"])
                min_qty = float(f["minQty"])
            elif f["filterType"] == "MIN_NOTIONAL":
                min_notional = float(f["minNotional"])
        return lot_step, min_qty, min_notional

    async def size_position(self, symbol: str, entry: float, stop: float) -> float:
        risk_usdt = self.settings.account_equity_usdt * self.settings.max_risk_per_trade
        stop_distance = max(entry - stop, entry * 0.0025)
        raw_qty = risk_usdt / stop_distance

        # Cap by allocation
        max_position_value = self.settings.account_equity_usdt * self.settings.max_symbol_allocation_pct
        raw_qty = min(raw_qty, max_position_value / entry)

        lot_step, min_qty, min_notional = await self._get_symbol_filters(symbol)
        qty = round_step(raw_qty, lot_step)
        if qty < min_qty:
            return 0.0
        if qty * entry < min_notional:
            return 0.0
        return float(qty)


# ============================================================
# Execution engine
# ============================================================


class ExecutionEngine:
    def __init__(self, settings: Settings, client: BinanceSpotClient, portfolio: Portfolio):
        self.settings = settings
        self.client = client
        self.portfolio = portfolio

    async def open_position(self, signal: Signal, qty: float) -> Position:
        if self.settings.paper_mode:
            position = Position(
                symbol=signal.symbol,
                side=signal.side,
                qty=qty,
                entry_price=signal.entry,
                stop_price=signal.stop,
                take_profit_price=signal.take_profit,
                opened_at=utc_now(),
                mode="paper",
            )
            self.portfolio.add_position(position)
            jsonl_append(f"{self.settings.data_dir}/trades.jsonl", {"event": "open", **asdict(position), "reason": signal.reason})
            logger.info("PAPER OPEN %s qty=%.6f entry=%.4f stop=%.4f tp=%.4f", signal.symbol, qty, signal.entry, signal.stop, signal.take_profit)
            return position

        order = await self.client.create_market_order(signal.symbol, signal.side, qty)
        fill_price = signal.entry
        if order.get("fills"):
            fill_price = sum(float(f["price"]) * float(f["qty"]) for f in order["fills"]) / sum(float(f["qty"]) for f in order["fills"])
        position = Position(
            symbol=signal.symbol,
            side=signal.side,
            qty=qty,
            entry_price=fill_price,
            stop_price=signal.stop,
            take_profit_price=signal.take_profit,
            opened_at=utc_now(),
            mode="live",
        )
        self.portfolio.add_position(position)
        jsonl_append(f"{self.settings.data_dir}/trades.jsonl", {"event": "open", **asdict(position), "reason": signal.reason, "order": order})
        logger.info("LIVE OPEN %s qty=%.6f fill=%.4f", signal.symbol, qty, fill_price)
        return position

    async def close_position(self, symbol: str, price: float, reason: str) -> Optional[TradeRecord]:
        pos = self.portfolio.get_position(symbol)
        if not pos:
            return None

        if not self.settings.paper_mode:
            side = "SELL" if pos.side == "BUY" else "BUY"
            await self.client.create_market_order(symbol, side, pos.qty)

        trade = self.portfolio.close_position(symbol, price, reason)
        if trade:
            jsonl_append(f"{self.settings.data_dir}/trades.jsonl", {"event": "close", **asdict(trade)})
            logger.info("CLOSE %s pnl=%.4f reason=%s", symbol, trade.pnl or 0.0, reason)
        return trade


# ============================================================
# Bot orchestrator
# ============================================================


class GeoMacroCryptoBot:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.client = BinanceSpotClient(settings)
        self.portfolio = Portfolio(settings)
        self.geo_state = GeoRiskState()
        self.strategy = StrategyEngine(settings)
        self.risk = RiskManager(settings, self.client)
        self.execution = ExecutionEngine(settings, self.client, self.portfolio)
        self.market_cache: Dict[str, List[Candle]] = {}
        self.running = True
        self.tasks: List[asyncio.Task] = []

    async def bootstrap(self) -> None:
        for symbol in self.settings.symbols:
            candles = await self.client.get_klines(symbol, self.settings.timeframe, limit=max(self.settings.ema_slow + 25, 250))
            self.market_cache[symbol] = candles
            logger.info("Bootstrapped %s with %d candles", symbol, len(candles))

    async def on_closed_candle(self, symbol: str, candle: Candle) -> None:
        cache = self.market_cache.setdefault(symbol, [])
        cache.append(candle)
        self.market_cache[symbol] = cache[-500:]

        df = self.strategy.build_dataframe(self.market_cache[symbol])
        signal_obj = self.strategy.generate_signal(symbol, df, self.geo_state)
        if not signal_obj:
            return

        existing = self.portfolio.get_position(symbol)
        if signal_obj.side == "BUY" and existing is None and self.portfolio.can_open_new_position(symbol):
            qty = await self.risk.size_position(symbol, signal_obj.entry, signal_obj.stop)
            if qty > 0:
                jsonl_append(f"{self.settings.data_dir}/signals.jsonl", asdict(signal_obj))
                await self.execution.open_position(signal_obj, qty)
            else:
                logger.info("Rejected %s due to exchange/risk filters", symbol)

        elif signal_obj.side == "SELL" and existing is not None:
            jsonl_append(f"{self.settings.data_dir}/signals.jsonl", asdict(signal_obj))
            await self.execution.close_position(symbol, signal_obj.entry, signal_obj.reason)

    async def monitor_positions(self) -> None:
        while self.running:
            for symbol, pos in list(self.portfolio.positions.items()):
                try:
                    price = await self.client.get_last_price(symbol)
                    if price <= pos.stop_price:
                        await self.execution.close_position(symbol, price, "stop_loss")
                    elif price >= pos.take_profit_price:
                        await self.execution.close_position(symbol, price, "take_profit")
                    elif self.settings.close_positions_end_of_session and not self.portfolio.is_within_trading_session():
                        await self.execution.close_position(symbol, price, "end_of_session")
                except Exception as exc:
                    logger.warning("monitor_positions error for %s: %s", symbol, exc)
            await asyncio.sleep(5)

    async def market_stream_task(self, symbol: str) -> None:
        async for candle, is_closed in self.client.stream_klines(symbol, self.settings.timeframe):
            if not self.running:
                break
            if is_closed:
                await self.on_closed_candle(symbol, candle)

    async def start(self) -> None:
        await self.bootstrap()
        self.tasks = [asyncio.create_task(self.monitor_positions(), name="monitor_positions")]
        for symbol in self.settings.symbols:
            self.tasks.append(asyncio.create_task(self.market_stream_task(symbol), name=f"stream_{symbol}"))

    async def stop(self) -> None:
        self.running = False
        for task in self.tasks:
            task.cancel()
        await self.client.close()

    def status(self) -> Dict[str, Any]:
        return {
            "paper_mode": self.settings.paper_mode,
            "symbols": self.settings.symbols,
            "positions": [asdict(p) for p in self.portfolio.positions.values()],
            "geo_state": {
                "severity": self.geo_state.severity,
                "direction": self.geo_state.direction,
                "last_update": self.geo_state.last_update,
                "last_title": self.geo_state.last_title,
            },
            "open_positions": len(self.portfolio.positions),
            "realized_pnl_today": self.portfolio.realized_pnl_today,
            "trades_opened_today": self.portfolio.trades_opened_today,
            "max_trades_per_day": self.settings.max_trades_per_day,
            "cooldown_minutes": self.settings.cooldown_minutes,
            "session": {
                "start_hour_local": self.settings.trading_start_hour_local,
                "end_hour_local": self.settings.trading_end_hour_local,
                "within_session": self.portfolio.is_within_trading_session(),
            },
            "server_time": utc_now(),
        }


BOT = GeoMacroCryptoBot(SETTINGS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await BOT.start()
    try:
        yield
    finally:
        await BOT.stop()


APP = FastAPI(title="Geo Macro Crypto Bot", version="1.0.0", lifespan=lifespan)


# ============================================================
# FastAPI routes
# ============================================================


@APP.get("/health")
async def health() -> Dict[str, Any]:
    return {"ok": True, "ts": utc_now()}


@APP.get("/status")
async def status() -> Dict[str, Any]:
    return BOT.status()


@APP.post("/webhook/tradingview")
async def tradingview_webhook(payload: TradingViewPayload) -> JSONResponse:
    if payload.secret != SETTINGS.webhook_secret:
        raise HTTPException(status_code=401, detail="invalid secret")

    # Optional: accept external confirmations or exits from TradingView alerts.
    record = payload.model_dump()
    record["ts"] = utc_now()
    jsonl_append(f"{SETTINGS.data_dir}/webhooks_tv.jsonl", record)

    symbol = payload.symbol.upper()
    if symbol not in SETTINGS.symbols:
        raise HTTPException(status_code=400, detail="symbol not enabled")

    # Example use case: external alert forces exit.
    if payload.side.upper() == "SELL" and BOT.portfolio.get_position(symbol):
        price = payload.price or await BOT.client.get_last_price(symbol)
        await BOT.execution.close_position(symbol, float(price), "tradingview_alert_exit")

    return JSONResponse({"ok": True, "message": "webhook received"})


@APP.post("/webhook/geo")
async def geo_webhook(event: GeoEvent) -> JSONResponse:
    if event.secret != SETTINGS.webhook_secret:
        raise HTTPException(status_code=401, detail="invalid secret")

    BOT.geo_state.update(event.severity, event.direction, event.title)
    payload = event.model_dump()
    payload["ts"] = utc_now()
    jsonl_append(f"{SETTINGS.data_dir}/geo_events.jsonl", payload)
    logger.info("Geo event updated: severity=%.2f direction=%s title=%s", event.severity, event.direction, event.title)
    return JSONResponse({"ok": True, "geo_state": BOT.status()["geo_state"]})


@APP.post("/backtest/run")
async def backtest_run(request: Request) -> JSONResponse:
    body = await request.json()
    symbol = body.get("symbol", "BTCUSDT").upper()
    interval = body.get("interval", SETTINGS.timeframe)
    limit = int(body.get("limit", 500))

    candles = await BOT.client.get_klines(symbol, interval, limit=limit)
    df = BOT.strategy.build_dataframe(candles)

    position: Optional[Dict[str, Any]] = None
    trades: List[Dict[str, Any]] = []
    balance = SETTINGS.account_equity_usdt
    geo = GeoRiskState()
    geo.update(0.8, "risk_off", "backtest default")

    for i in range(max(SETTINGS.ema_slow + 5, 210), len(df)):
        slice_df = df.iloc[: i + 1].copy()
        row = slice_df.iloc[-1]
        signal_obj = BOT.strategy.generate_signal(symbol, slice_df, geo)
        price = float(row["close"])

        if position is None and signal_obj and signal_obj.side == "BUY":
            stop = signal_obj.stop
            risk_usdt = balance * SETTINGS.max_risk_per_trade
            stop_distance = max(price - stop, price * 0.0025)
            qty = risk_usdt / stop_distance
            position = {"entry": price, "stop": stop, "tp": signal_obj.take_profit, "qty": qty, "opened_at": int(row["close_time"])}
        elif position is not None:
            if price <= position["stop"] or price >= position["tp"] or (signal_obj and signal_obj.side == "SELL"):
                pnl = (price - position["entry"]) * position["qty"]
                balance += pnl
                trades.append(
                    {
                        "entry": position["entry"],
                        "exit": price,
                        "qty": position["qty"],
                        "pnl": pnl,
                        "opened_at": position["opened_at"],
                        "closed_at": int(row["close_time"]),
                    }
                )
                position = None

    wins = sum(1 for t in trades if t["pnl"] > 0)
    results = {
        "symbol": symbol,
        "interval": interval,
        "trades": len(trades),
        "wins": wins,
        "win_rate": round(wins / len(trades), 4) if trades else 0.0,
        "net_pnl": round(balance - SETTINGS.account_equity_usdt, 2),
        "ending_balance": round(balance, 2),
        "sample": trades[-10:],
    }
    jsonl_append(f"{SETTINGS.data_dir}/backtests.jsonl", {"ts": utc_now(), **results})
    return JSONResponse(results)


# ============================================================
# Entrypoint
# ============================================================


if __name__ == "__main__":
    uvicorn.run(APP, host=SETTINGS.host, port=SETTINGS.port, log_level=SETTINGS.log_level.lower())
