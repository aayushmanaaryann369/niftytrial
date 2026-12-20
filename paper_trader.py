"""
Paper Trader for Nifty 50 Swarm Arbitrage Bot
Handles both BUY and SELL option trades with different exit logic.

BUY exits: TSL OR strong reversal signal — whichever triggers first, immediate exit.
SELL exits: TSL OR strong reversal signal — but only after 1 hour from entry.

Exit LTP monitoring:
  PRIMARY: WebSocket state cache (real-time, checked every 3s)
  BACKUP:  REST API (real market prices, slight lag — logged when used)
"""

import asyncio
import logging
import os
import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict

import aiohttp

from memory_manager import SwarmMemoryManager
from trade_decision_engine import FinalVerdict

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.PaperTrader")


@dataclass
class ActiveTrade:
    trade_type: str       # "BUY" or "SELL"
    direction: str        # "BULL" or "BEAR"
    option_type: str      # "CE" or "PE"
    strike_price: int
    instrument_key: str
    entry_price: float
    entry_time: datetime
    entry_reason: str
    arb_context: str
    group_scores: Dict

    # Tracking
    trough: float = 0.0          # Lowest price seen (for SELL)
    peak: float = 0.0            # Highest price seen (for BUY)
    trailing_sl: Optional[float] = None

    # Reversal tracking
    reversal_tick_count: int = 0

    # Real order info
    real_order_id: Optional[str] = None
    real_fill_price: Optional[float] = None


class PaperTrader:
    """Executes paper trades for both BUY and SELL options.
    Tracks TSL, reversal signals, and logs to PostgreSQL."""

    # BUY trade parameters
    BUY_HARD_SL_PCT = 0.30         # 30% of premium = hard stop loss
    BUY_TRAIL_ACTIVATE_PCT = 0.20  # Activate trail at 20% gain
    BUY_TRAIL_DISTANCE_PCT = 0.12  # Trail 12% below peak
    BUY_FORCE_EXIT_TIME = "15:20:00"

    # SELL trade parameters
    SELL_PHASE3_TRAIL_PCT = 0.12   # 12% above trough (base TSL from entry)
    SELL_PHASE4_TRAIL_PCT = 0.08   # 8% above trough when profit >= 30%
    SELL_PHASE5_TARGET_PCT = 0.50  # Hard exit at 50% premium decay
    SELL_FORCE_EXIT_TIME = "15:20:00"
    SELL_MIN_HOLD_SECONDS = 3600   # 1 hour lock
    SELL_CATASTROPHIC_SL_PCT = 0.50  # 50% premium spike = 1.5× entry (black swan only)
    # At lock expiry, if premium is above entry (in loss), cap the TSL anchor to
    # entry_price so the TSL is set from entry, not from a historical dip during lock.
    # This prevents the lock from masking a large adverse move and exiting far in loss.
    SELL_LOCK_EXPIRY_RESET_TROUGH = True

    # Reversal settings
    REVERSAL_CONFIRMATION_TICKS = 7  # Must hold for 7 consecutive checks
    REVERSAL_MIN_SCORE = 15          # Combined group score needed

    # OTM strike selection for SELL
    SELL_PREMIUM_MIN = 30.0
    SELL_PREMIUM_MAX = 200.0

    def __init__(self, access_token: str, resolver, lot_size: int = 65,
                 state_cache: Optional[Dict] = None, ws_engine = None):
        self.access_token = access_token
        self.resolver = resolver
        self.lot_size = lot_size
        self.state_cache = state_cache or {}  # Upstox WS state cache reference
        self.ws_engine = ws_engine
        self.mem = SwarmMemoryManager()
        self.shoonya_sub_func = None

        # Active positions
        self.buy_trade: Optional[ActiveTrade] = None
        self.sell_trade: Optional[ActiveTrade] = None

        # HTTP session for REST LTP polling (created on demand)
        self._http_session: Optional[aiohttp.ClientSession] = None
        self._last_rest_call: Dict[str, datetime] = {}

        # Poll tasks
        self._buy_poll_task: Optional[asyncio.Task] = None
        self._sell_poll_task: Optional[asyncio.Task] = None

        # Shoonya WS LTP getter — injected by main_swarm after boot.
        # Signature: shoonya_ltp_getter(strike: int, opt_type: str) -> Optional[float]
        # Set to None until Shoonya WS is connected; _get_exit_ltp falls back
        # to Upstox WS cache then REST if this returns None.
        self.shoonya_ltp_getter: Optional[callable] = None
        self.shoonya_rest_ltp_getter: Optional[callable] = None

        # Asyncio locks to prevent race conditions between
        # REST poll tasks and main evaluation loop
        self._buy_lock = asyncio.Lock()
        self._sell_lock = asyncio.Lock()

    def _save_active_trades(self):
        """Persists self.buy_trade and self.sell_trade to a local active_trades.json file."""
        data = {}
        for trade_attr in ('buy_trade', 'sell_trade'):
            trade = getattr(self, trade_attr)
            if trade:
                data[trade_attr] = {
                    "trade_type": trade.trade_type,
                    "direction": trade.direction,
                    "option_type": trade.option_type,
                    "strike_price": trade.strike_price,
                    "instrument_key": trade.instrument_key,
                    "entry_price": trade.entry_price,
                    "entry_time": trade.entry_time.isoformat(),
                    "entry_reason": trade.entry_reason,
                    "arb_context": trade.arb_context,
                    "group_scores": trade.group_scores,
                    "trough": trade.trough,
                    "peak": trade.peak,
                    "trailing_sl": trade.trailing_sl,
                    "reversal_tick_count": trade.reversal_tick_count,
                    "real_order_id": trade.real_order_id,
                    "real_fill_price": trade.real_fill_price,
                }
            else:
                data[trade_attr] = None

        try:
            with open("active_trades.json", "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
            logger.info("✓ Persisted active trades state to active_trades.json")
        except Exception as e:
            logger.error(f"Error saving active trades: {e}")

    def load_active_trades(self):
        """Loads and restores active trades from active_trades.json if it exists."""
        if not os.path.exists("active_trades.json"):
            return

        try:
            with open("active_trades.json", "r", encoding="utf-8") as f:
                data = json.load(f)

            # Restore BUY trade
            b_data = data.get("buy_trade")
            if b_data:
                self.buy_trade = ActiveTrade(
                    trade_type=b_data["trade_type"],
                    direction=b_data["direction"],
                    option_type=b_data["option_type"],
                    strike_price=b_data["strike_price"],
                    instrument_key=b_data["instrument_key"],
                    entry_price=b_data["entry_price"],
                    entry_time=datetime.fromisoformat(b_data["entry_time"]),
                    entry_reason=b_data["entry_reason"],
                    arb_context=b_data["arb_context"],
                    group_scores=b_data["group_scores"],
                    trough=b_data.get("trough", b_data["entry_price"]),
                    peak=b_data.get("peak", b_data["entry_price"]),
                    trailing_sl=b_data.get("trailing_sl"),
                    reversal_tick_count=b_data.get("reversal_tick_count", 0),
                    real_order_id=b_data.get("real_order_id"),
                    real_fill_price=b_data.get("real_fill_price"),
                )
                logger.info(f"🚀 Restored open BUY trade from JSON: {self.buy_trade.option_type} {self.buy_trade.strike_price}")
                self._buy_poll_task = asyncio.create_task(self._poll_buy_exit())

            # Restore SELL trade
            s_data = data.get("sell_trade")
            if s_data:
                self.sell_trade = ActiveTrade(
                    trade_type=s_data["trade_type"],
                    direction=s_data["direction"],
                    option_type=s_data["option_type"],
                    strike_price=s_data["strike_price"],
                    instrument_key=s_data["instrument_key"],
                    entry_price=s_data["entry_price"],
                    entry_time=datetime.fromisoformat(s_data["entry_time"]),
                    entry_reason=s_data["entry_reason"],
                    arb_context=s_data["arb_context"],
                    group_scores=s_data["group_scores"],
                    trough=s_data.get("trough", s_data["entry_price"]),
                    peak=s_data.get("peak", s_data["entry_price"]),
                    trailing_sl=s_data.get("trailing_sl"),
                    reversal_tick_count=s_data.get("reversal_tick_count", 0),
                    real_order_id=s_data.get("real_order_id"),
                    real_fill_price=s_data.get("real_fill_price"),
                )
                logger.info(f"🚀 Restored open SELL trade from JSON: {self.sell_trade.option_type} {self.sell_trade.strike_price}")
                self._sell_poll_task = asyncio.create_task(self._poll_sell_exit())

        except Exception as e:
            logger.error(f"Error loading active trades: {e}")

    @property
    def has_active_buy(self) -> bool:
        return self.buy_trade is not None

    @property
    def has_active_sell(self) -> bool:
        return self.sell_trade is not None

    async def _ensure_session(self):
        if not self._http_session or self._http_session.closed:
            self._http_session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=3)
            )

    async def enter_trade(self, verdict: FinalVerdict, index_ltp: float,
                          state_cache: Dict, trading_expiry: Optional[datetime.date] = None) -> bool:
        """Execute paper trade entry based on verdict."""
        if verdict.trade_type == "BUY":
            return await self._enter_buy(verdict, index_ltp, state_cache, trading_expiry)
        elif verdict.trade_type == "SELL":
            return await self._enter_sell(verdict, index_ltp, state_cache, trading_expiry)
        return False

    async def _enter_buy(self, verdict: FinalVerdict, index_ltp: float,
                          state_cache: Dict, trading_expiry: Optional[datetime.date] = None) -> bool:
        """BUY entry: ATM or 1-strike OTM."""
        if trading_expiry is None:
            trading_expiry = self.resolver.get_trading_expiry()

        async with self._buy_lock:
            if self.buy_trade:
                return False

            atm = round(index_ltp / 50) * 50

            # For BUY: use ATM or 1 OTM for maximum delta exposure
            strikes_to_try = [atm]
            if verdict.option_type == "CE":
                strikes_to_try.append(atm + 50)  # 1 OTM for CE
            else:
                strikes_to_try.append(atm - 50)  # 1 OTM for PE

            for strike in strikes_to_try:
                # Dynamic Subscription check: if target strike moves beyond originally subscribed ATM+-5
                if strike not in self.resolver.subscribed_strikes:
                    ce_key = self.resolver.get_option_key_for_expiry(strike, "CE", trading_expiry)
                    pe_key = self.resolver.get_option_key_for_expiry(strike, "PE", trading_expiry)
                    if ce_key and pe_key:
                        logger.info(f"Target BUY strike {strike} is outside ATM±5. Sending dynamic WS subscription request...")
                        if self.ws_engine:
                            subscribed = await self.ws_engine.subscribe([ce_key, pe_key], mode="full_d30")
                            if subscribed:
                                self.resolver.subscribed_strikes.add(strike)
                                if self.shoonya_sub_func:
                                    self.shoonya_sub_func(strike, "CE")
                                    self.shoonya_sub_func(strike, "PE")
                                logger.info(f"Successfully subscribed dynamically to strike {strike}. Waiting 1s for ticks...")
                                await asyncio.sleep(1.0)
                            else:
                                logger.warning(f"Dynamic subscription failed for strike {strike}. Skipping trade.")
                                continue
                        else:
                            logger.warning(f"No WS engine reference to subscribe strike {strike}. Skipping trade.")
                            continue
                    else:
                        continue

                key = self.resolver.get_option_key_for_expiry(strike, verdict.option_type, trading_expiry)
                if not key:
                    continue

                 # Get entry price prioritizing Shoonya sources, falling back to Upstox as last resort
                entry_price = 0.0
                if self.shoonya_ltp_getter is not None:
                    try:
                        shoonya_ltp = self.shoonya_ltp_getter(strike, verdict.option_type)
                        if shoonya_ltp and shoonya_ltp > 0:
                            entry_price = shoonya_ltp
                    except Exception:
                        pass

                if entry_price <= 0 and self.shoonya_rest_ltp_getter is not None:
                    try:
                        shoonya_rest_ltp = await self.shoonya_rest_ltp_getter(strike, verdict.option_type)
                        if shoonya_rest_ltp and shoonya_rest_ltp > 0:
                            entry_price = shoonya_rest_ltp
                    except Exception:
                        pass

                if entry_price <= 0:
                    cached = state_cache.get(key, {})
                    entry_price = float(cached.get("ltp", 0))
                    if entry_price <= 0:
                        entry_price = await self._fetch_ltp(key)

                if entry_price and entry_price > 0:
                    self.buy_trade = ActiveTrade(
                        trade_type="BUY",
                        direction=verdict.direction,
                        option_type=verdict.option_type,
                        strike_price=strike,
                        instrument_key=key,
                        entry_price=entry_price,
                        entry_time=datetime.now(IST),
                        entry_reason=verdict.reasoning,
                        arb_context=verdict.arb_context,
                        group_scores=verdict.group_scores,
                        peak=entry_price,
                        trough=entry_price,
                    )

                    logger.info(f"🎯 BUY ENTRY: {verdict.option_type} {strike} @ {entry_price:.2f} "
                                 f"| SL={entry_price * (1 - self.BUY_HARD_SL_PCT):.2f}")

                    # Start poll for exit monitoring
                    self._buy_poll_task = asyncio.create_task(
                        self._poll_buy_exit()
                    )
                    self._save_active_trades()
                    return True

            logger.warning(f"BUY entry failed: no valid strike near ATM={atm}")
            return False

    async def _enter_sell(self, verdict: FinalVerdict, index_ltp: float,
                          state_cache: Dict, trading_expiry: Optional[datetime.date] = None) -> bool:
        """SELL entry: 2-4 strikes OTM, premium Rs.30-200."""
        if trading_expiry is None:
            trading_expiry = self.resolver.get_trading_expiry()

        async with self._sell_lock:
            if self.sell_trade:
                return False

            atm = round(index_ltp / 50) * 50
            direction_mult = -1 if verdict.option_type == "PE" else 1

            for offset in range(2, 6):
                strike = atm + direction_mult * offset * 50
                # Dynamic Subscription check: if target strike moves beyond originally subscribed ATM+-5
                if strike not in self.resolver.subscribed_strikes:
                    ce_key = self.resolver.get_option_key_for_expiry(strike, "CE", trading_expiry)
                    pe_key = self.resolver.get_option_key_for_expiry(strike, "PE", trading_expiry)
                    if ce_key and pe_key:
                        logger.info(f"Target SELL strike {strike} is outside ATM±5. Sending dynamic WS subscription request...")
                        if self.ws_engine:
                            subscribed = await self.ws_engine.subscribe([ce_key, pe_key], mode="full_d30")
                            if subscribed:
                                self.resolver.subscribed_strikes.add(strike)
                                if self.shoonya_sub_func:
                                    self.shoonya_sub_func(strike, "CE")
                                    self.shoonya_sub_func(strike, "PE")
                                logger.info(f"Successfully subscribed dynamically to strike {strike}. Waiting 1s for ticks...")
                                await asyncio.sleep(1.0)
                            else:
                                logger.warning(f"Dynamic subscription failed for strike {strike}. Skipping trade.")
                                continue
                        else:
                            logger.warning(f"No WS engine reference to subscribe strike {strike}. Skipping trade.")
                            continue
                    else:
                        continue

                key = self.resolver.get_option_key_for_expiry(strike, verdict.option_type, trading_expiry)
                if not key:
                    continue

                # Get premium prioritizing Shoonya sources, falling back to Upstox as last resort
                premium = 0.0
                if self.shoonya_ltp_getter is not None:
                    try:
                        shoonya_ltp = self.shoonya_ltp_getter(strike, verdict.option_type)
                        if shoonya_ltp and shoonya_ltp > 0:
                            premium = shoonya_ltp
                    except Exception:
                        pass

                if premium <= 0 and self.shoonya_rest_ltp_getter is not None:
                    try:
                        shoonya_rest_ltp = await self.shoonya_rest_ltp_getter(strike, verdict.option_type)
                        if shoonya_rest_ltp and shoonya_rest_ltp > 0:
                            premium = shoonya_rest_ltp
                    except Exception:
                        pass

                if premium <= 0:
                    cached = state_cache.get(key, {})
                    premium = float(cached.get("ltp", 0))
                    if premium <= 0:
                        premium = await self._fetch_ltp(key)

                if premium is None or premium <= 0:
                    continue

                if premium > self.SELL_PREMIUM_MAX:
                    continue
                if premium < self.SELL_PREMIUM_MIN:
                    break  # Further OTM will be cheaper

                if self.SELL_PREMIUM_MIN <= premium <= self.SELL_PREMIUM_MAX:
                    self.sell_trade = ActiveTrade(
                        trade_type="SELL",
                        direction=verdict.direction,
                        option_type=verdict.option_type,
                        strike_price=strike,
                        instrument_key=key,
                        entry_price=premium,
                        entry_time=datetime.now(IST),
                        entry_reason=verdict.reasoning,
                        arb_context=verdict.arb_context,
                        group_scores=verdict.group_scores,
                        trough=premium,
                        peak=premium,
                    )

                    logger.info(f"🎯 SELL ENTRY: {verdict.option_type} {strike} @ {premium:.2f} "
                                 f"| TSL_Base={premium * (1 + self.SELL_PHASE3_TRAIL_PCT):.2f}")

                    self._sell_poll_task = asyncio.create_task(
                        self._poll_sell_exit()
                    )
                    self._save_active_trades()
                    return True

            logger.warning(f"SELL entry failed: no viable OTM strike")
            return False

    # ---- BUY Exit Monitoring ----

    def _get_ws_ltp(self, instrument_key: str) -> Optional[float]:
        """Get LTP from WebSocket state cache.
        Returns real market price from WS directly, or None if missing."""
        entry = self.state_cache.get(instrument_key, {})
        ltp = float(entry.get("ltp", 0))
        if ltp > 0:
            return ltp
        return None

    async def _get_exit_ltp(self, instrument_key: str,
                             strike: Optional[int] = None,
                             opt_type: Optional[str] = None) -> Optional[float]:
        """Get real market LTP for exit monitoring — SL, TSL, target tracking.

        Priority:
          1. Shoonya WS tick cache (primary — injected by real_trader after boot)
          2. Shoonya REST API fallback (via injected helper)
          3. Upstox WS state cache (fast, real-time)
          4. Upstox REST API (last resort — throttled to 15s, will log a warning)
        """
        # 1. Shoonya WS tick cache — primary for active trade price tracking
        if self.shoonya_ltp_getter is not None and strike is not None and opt_type is not None:
            try:
                ltp = self.shoonya_ltp_getter(strike, opt_type)
                if ltp and ltp > 0:
                    return ltp
            except Exception:
                pass  # Never let a getter error block monitoring

        # 2. Shoonya REST API fallback
        if self.shoonya_rest_ltp_getter is not None and strike is not None and opt_type is not None:
            try:
                ltp = await self.shoonya_rest_ltp_getter(strike, opt_type)
                if ltp and ltp > 0:
                    logger.info(f"⚠ Using Shoonya REST LTP for {strike} {opt_type}: {ltp:.2f} (WS ticks dry)")
                    return ltp
            except Exception:
                pass

        # 3. Upstox WS state cache
        ltp = self._get_ws_ltp(instrument_key)
        if ltp is not None:
            return ltp

        # 4. REST fallback — real market data, slight lag
        ltp = await self._fetch_ltp(instrument_key)
        if ltp and ltp > 0:
            logger.info(f"⚠ Using Upstox REST LTP for {instrument_key}: {ltp:.2f} (Shoonya WS/REST and Upstox WS all dry)")
            return ltp
        return None

    async def _poll_buy_exit(self):
        """Poll every 3s for BUY trade exit.
        Exit if: TSL hit OR strong reversal signal (immediate, no time lock).
        PRIMARY price source: Shoonya WS tick cache.
        Fallback: Upstox WS cache -> REST API."""
        consecutive_failures = 0

        while self.buy_trade:
            await asyncio.sleep(3.0)
            trade = self.buy_trade
            if not trade:
                break

            ltp = await self._get_exit_ltp(trade.instrument_key, trade.strike_price, trade.option_type)
            if ltp is None or ltp == 0:
                consecutive_failures += 1
                if consecutive_failures >= 20:
                    logger.critical("BUY: 60s price blindness (WS+REST). Force exit.")
                    await self._exit_buy(trade.peak, "Price_Unrecoverable")
                    break
                continue
            consecutive_failures = 0

            if ltp > trade.peak:
                trade.peak = ltp
                self._save_active_trades()

            # Hard SL: 30% loss
            sl_price = trade.entry_price * (1 - self.BUY_HARD_SL_PCT)
            if ltp <= sl_price:
                await self._exit_buy(ltp, f"Hard_SL @ {ltp:.2f} (SL={sl_price:.2f})")
                break

            # Trailing SL
            gain_pct = (ltp - trade.entry_price) / trade.entry_price
            if gain_pct >= self.BUY_TRAIL_ACTIVATE_PCT:
                tsl = trade.peak * (1 - self.BUY_TRAIL_DISTANCE_PCT)
                if trade.trailing_sl is None or tsl > trade.trailing_sl:
                    trade.trailing_sl = tsl
                    self._save_active_trades()
                if ltp <= trade.trailing_sl:
                    await self._exit_buy(ltp, f"TSL @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break

            # Force exit time
            now_t = datetime.now(IST).strftime("%H:%M:%S")
            if now_t >= self.BUY_FORCE_EXIT_TIME:
                await self._exit_buy(ltp, "Force_Exit_1520")
                break

    async def check_buy_reversal(self, net_score: int, group_directions: list):
        """Called from main loop to check reversal for BUY trade.
        Immediate exit if reversal confirmed (no time lock for BUY)."""
        trade = self.buy_trade
        if not trade:
            return

        adverse = False
        if trade.direction == "BULL" and net_score <= -self.REVERSAL_MIN_SCORE:
            bear_count = sum(1 for d in group_directions if d == "BEAR")
            if bear_count >= 3:
                adverse = True
        elif trade.direction == "BEAR" and net_score >= self.REVERSAL_MIN_SCORE:
            bull_count = sum(1 for d in group_directions if d == "BULL")
            if bull_count >= 3:
                adverse = True

        if adverse:
            trade.reversal_tick_count += 1
            logger.info(f"⚠ BUY Reversal tick #{trade.reversal_tick_count}/{self.REVERSAL_CONFIRMATION_TICKS}")
            if trade.reversal_tick_count >= self.REVERSAL_CONFIRMATION_TICKS:
                ltp = await self._get_exit_ltp(trade.instrument_key, trade.strike_price, trade.option_type)
                await self._exit_buy(ltp or trade.peak, "Signal_Reversal")
        else:
            trade.reversal_tick_count = 0

    async def _exit_buy(self, exit_price: float, reason: str):
        async with self._buy_lock:
            trade = self.buy_trade
            if not trade:
                return

            # BUY PnL: profit when price goes UP
            pnl = (exit_price - trade.entry_price) * self.lot_size
            logger.info(f"{'✅' if pnl > 0 else '❌'} BUY EXIT: {reason} | "
                         f"{trade.option_type} {trade.strike_price} | "
                         f"{trade.entry_price:.2f}→{exit_price:.2f} | PnL: Rs.{pnl:.2f}")

            await self.mem.log_buy_trade(
                entry_time=trade.entry_time,
                exit_time=datetime.now(IST),
                direction=trade.direction,
                option_type=trade.option_type,
                strike_price=trade.strike_price,
                instrument_key=trade.instrument_key,
                entry_price=trade.entry_price,
                exit_price=exit_price,
                sl_price=trade.trailing_sl or (trade.entry_price * (1 - self.BUY_HARD_SL_PCT)),
                entry_reason=trade.entry_reason,
                exit_reason=reason,
                pnl=pnl,
                group_scores=trade.group_scores,
                arbitrage_context=trade.arb_context,
            )
            self.buy_trade = None
            self._save_active_trades()

    # ---- SELL Exit Monitoring ----

    async def _poll_sell_exit(self):
        """Poll every 3s for SELL trade exit.
        TSL + reversal exits ONLY after 1-hour lock.
        PRIMARY price source: Shoonya WS tick cache.
        Fallback: Upstox WS cache -> REST API.

        Lock-expiry trough reset:
          During the lock, trough tracks the lowest premium seen. If the premium
          dipped then reversed hard, the trough-anchored TSL would be far below the
          current price — meaning the lock masked a large adverse move and the bot
          would exit deep in loss the moment the lock opens.
          Fix: at lock expiry, reset trough to max(trough, entry_price) so the TSL
          is anchored to at most the entry price, not a historical dip. This caps the
          post-lock TSL at entry * (1 + PHASE3_PCT) and prevents runaway losses.
        """
        consecutive_failures = 0
        _lock_expiry_reset_done = False  # one-shot flag per trade

        while self.sell_trade:
            await asyncio.sleep(3.0)
            trade = self.sell_trade
            if not trade:
                break

            ltp = await self._get_exit_ltp(trade.instrument_key, trade.strike_price, trade.option_type)
            if ltp is None or ltp == 0:
                consecutive_failures += 1
                if consecutive_failures >= 20:
                    logger.critical("SELL: 60s price blindness (Shoonya WS+Upstox WS+REST). Force exit.")
                    await self._exit_sell(trade.trough, "Price_Unrecoverable")
                    break
                continue
            consecutive_failures = 0

            entry = trade.entry_price
            time_in_trade = (datetime.now(IST) - trade.entry_time).total_seconds()
            locked = time_in_trade < self.SELL_MIN_HOLD_SECONDS

            if locked:
                # During 1-hour lock: track trough but only apply catastrophic SL.
                # Theta decay needs time to work — no normal TSL during lock.
                if ltp < trade.trough:
                    trade.trough = ltp
                    self._save_active_trades()
                catastrophic_sl = entry * (1 + self.SELL_CATASTROPHIC_SL_PCT)
                if ltp >= catastrophic_sl:
                    await self._exit_sell(ltp, f"Catastrophic_SL_Lock @ {ltp:.2f} (>{catastrophic_sl:.2f})")
                    break
                continue

            # ---- Lock just expired — one-shot trough reset ----
            # If the premium rose above entry during the lock (we're in loss territory),
            # reset trough to entry_price so the TSL is anchored from entry, not from
            # a historical dip. This prevents exiting far in loss on lock expiry.
            if not _lock_expiry_reset_done:
                _lock_expiry_reset_done = True
                if trade.trough < entry:
                    # Premium dipped during lock then recovered — reset anchor to entry
                    old_trough = trade.trough
                    trade.trough = entry
                    self._save_active_trades()
                    logger.info(
                        f"⚙ SELL lock expired: trough reset {old_trough:.2f} → {entry:.2f} "
                        f"(current ltp={ltp:.2f}). TSL now anchored from entry."
                    )
                else:
                    logger.info(
                        f"⚙ SELL lock expired: trough={trade.trough:.2f} <= entry={entry:.2f}, "
                        f"no reset needed (in profit). ltp={ltp:.2f}"
                    )

            # Update trough with current ltp (post-lock, normal tracking)
            if ltp < trade.trough:
                trade.trough = ltp
                self._save_active_trades()
            trough = trade.trough
            profit_pct = (entry - trough) / entry  # Positive = profit for seller

            # Phase 5: Hard target — 50% premium decay
            if profit_pct >= self.SELL_PHASE5_TARGET_PCT:
                await self._exit_sell(ltp, f"Target_50% @ {ltp:.2f}")
                break

            # Phase 4: Tight trail (8%) when profit >= 30%
            if profit_pct >= 0.30:
                tsl = round(trough * (1 + self.SELL_PHASE4_TRAIL_PCT), 2)
                if trade.trailing_sl is None or tsl < trade.trailing_sl:
                    trade.trailing_sl = tsl
                    self._save_active_trades()
                if ltp >= trade.trailing_sl:
                    await self._exit_sell(ltp, f"TSL_P4 @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break

            # Phase 3: Base trail (12%) - active after lock
            else:
                tsl = round(trough * (1 + self.SELL_PHASE3_TRAIL_PCT), 2)
                if trade.trailing_sl is None or tsl < trade.trailing_sl:
                    trade.trailing_sl = tsl
                    self._save_active_trades()
                if ltp >= trade.trailing_sl:
                    await self._exit_sell(ltp, f"TSL_P3 @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break

            # Force exit time
            now_t = datetime.now(IST).strftime("%H:%M:%S")
            if now_t >= self.SELL_FORCE_EXIT_TIME:
                await self._exit_sell(ltp, "Force_Exit_1525")
                break

    async def check_sell_reversal(self, net_score: int, group_directions: list):
        """Called from main loop. Reversal exits only after 1-hour lock."""
        trade = self.sell_trade
        if not trade:
            return

        # Check 1-hour lock
        time_in_trade = (datetime.now(IST) - trade.entry_time).total_seconds()
        if time_in_trade < self.SELL_MIN_HOLD_SECONDS:
            trade.reversal_tick_count = 0
            return

        adverse = False
        # SELL PE = bullish position. Reversal = bearish signal.
        if trade.option_type == "PE" and net_score <= -self.REVERSAL_MIN_SCORE:
            bear_count = sum(1 for d in group_directions if d == "BEAR")
            if bear_count >= 3:
                adverse = True
        # SELL CE = bearish position. Reversal = bullish signal.
        elif trade.option_type == "CE" and net_score >= self.REVERSAL_MIN_SCORE:
            bull_count = sum(1 for d in group_directions if d == "BULL")
            if bull_count >= 3:
                adverse = True

        if adverse:
            trade.reversal_tick_count += 1
            logger.info(f"⚠ SELL Reversal tick #{trade.reversal_tick_count}/{self.REVERSAL_CONFIRMATION_TICKS}")
            if trade.reversal_tick_count >= self.REVERSAL_CONFIRMATION_TICKS:
                ltp = await self._get_exit_ltp(trade.instrument_key, trade.strike_price, trade.option_type)
                await self._exit_sell(ltp or trade.trough, "Signal_Reversal")
        else:
            trade.reversal_tick_count = 0

    async def _exit_sell(self, exit_price: float, reason: str):
        async with self._sell_lock:
            trade = self.sell_trade
            if not trade:
                return

            # SELL PnL: profit when premium FALLS
            pnl = (trade.entry_price - exit_price) * self.lot_size
            logger.info(f"{'✅' if pnl > 0 else '❌'} SELL EXIT: {reason} | "
                         f"{trade.option_type} {trade.strike_price} | "
                         f"{trade.entry_price:.2f}→{exit_price:.2f} | PnL: Rs.{pnl:.2f}")

            await self.mem.log_sell_trade(
                entry_time=trade.entry_time,
                exit_time=datetime.now(IST),
                direction=trade.direction,
                option_type=trade.option_type,
                strike_price=trade.strike_price,
                instrument_key=trade.instrument_key,
                entry_price=trade.entry_price,
                exit_price=exit_price,
                sl_price=trade.trailing_sl or (trade.entry_price * 1.12),
                entry_reason=trade.entry_reason,
                exit_reason=reason,
                pnl=pnl,
                group_scores=trade.group_scores,
                arbitrage_context=trade.arb_context,
            )
            self.sell_trade = None
            self._save_active_trades()

    # ---- REST LTP Fetch ----

    async def _fetch_ltp(self, instrument_key: str) -> Optional[float]:
        """Fetch option LTP via REST. Only called during active trades as fallback."""
        now_dt = datetime.now(timezone.utc)
        last_call = self._last_rest_call.get(instrument_key)
        
        # Throttle to once every 15 seconds per instrument
        if last_call and (now_dt - last_call).total_seconds() < 15:
            return None

        self._last_rest_call[instrument_key] = now_dt
        
        try:
            url = f"https://api.upstox.com/v2/market-quote/ltp?instrument_key={instrument_key}"
            headers = {
                "Accept": "application/json",
                "Authorization": f"Bearer {self.access_token}"
            }
            
            from api_helper import get_proxy_url
            import requests
            
            def _req():
                proxy_val = get_proxy_url()
                proxies = None
                if proxy_val:
                    proxies = {
                        'http': proxy_val,
                        'https': proxy_val
                    }
                return requests.get(url, headers=headers, proxies=proxies, timeout=3)
                
            loop = asyncio.get_event_loop()
            resp = await loop.run_in_executor(None, _req)
            
            if resp.status_code != 200:
                return None
            body = resp.json()
            data = body.get("data", {})
            if not data:
                return None
            item = next(iter(data.values()))
            return float(item["last_price"])
        except Exception as e:
            logger.debug(f"LTP fetch error for {instrument_key}: {e}")
            return None

    async def cleanup(self):
        if self._http_session and not self._http_session.closed:
            await self._http_session.close()
