"""
realtrade.py — Shoonya (Finvasia) Real Order Execution Engine
for NIFTY 50 Swarm Arbitrage Bot.

Key features:
  - shoonya_tick_cache: shared dict populated by WS callback; primary LTP source
  - _get_shoonya_ltp(): microsecond lookup from tick cache by (strike, opt_type)
  - enter_trade_direct(): immediate order placement on entry signal (no poll lag)
  - _ws_keepalive_loop(): persistent background reconnect + token refresh
  - Heartbeat: get_order_book() when positions are live (tracks fills/orphans)
  - Heartbeat: get_quotes(NSE|26000) when no positions (lightweight ping)
"""

import asyncio
import logging
import os
import time
import csv
import copy
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict

import yaml
import bot_config
from paper_trader import ActiveTrade

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.RealTrader")

CRED_PATH = os.path.join(os.path.dirname(__file__), "cred.yml")


def _build_api():
    """Return an authenticated NorenApiPy instance supporting OAuth."""
    try:
        from api_helper import NorenApiPy
        return NorenApiPy()
    except ImportError as e:
        logger.critical("api_helper.NorenApiPy not found: %s", e, exc_info=True)
        return None


class RealTrader:
    """
    Real-market order execution engine.
    - Maintains a live shoonya_tick_cache for option price lookups.
    - Routes entry signals directly from the decision engine (no poll lag).
    - Monitors paper_trader exit signals and places matching Shoonya orders.
    - Keeps Shoonya WebSocket alive with auto-reconnect.
    """

    ENTRY_POLL_INTERVAL    = 0.50   # s — idle pre-position loop
    ACTIVE_POLL_INTERVAL   = 0.25   # s — tight loop while position is live
    CONFIRM_POLL_INTERVAL  = 0.50   # s — fill confirmation polling
    CONFIRM_TIMEOUT_S      = 20     # s — cancel + retry if unfilled
    MAX_RETRIES            = 3      # price-chase retries before orphan
    HEARTBEAT_IDLE_INTERVAL  = 60   # s — lightweight ping (no positions)
    HEARTBEAT_ACTIVE_INTERVAL = 15  # s — order_book poll (during live positions)
    WS_CHECK_INTERVAL      = 30     # s — WS keepalive check cycle
    WS_RECONNECT_DELAY     = 5      # s — wait before reconnect attempt

    TICK_SIZE              = 0.05
    PRODUCT_TYPE           = "I"    # Intraday
    EXCHANGE               = "NFO"
    RETENTION              = "DAY"

    def __init__(self, paper_trader, resolver):
        self.paper_trader  = paper_trader
        self.resolver      = resolver
        self.api           = _build_api()

        self._prev_buy_trade  = None
        self._prev_sell_trade = None

        self._buy_order_id:  Optional[str] = None
        self._sell_order_id: Optional[str] = None

        self.buy_trade: Optional[ActiveTrade] = None
        self.sell_trade: Optional[ActiveTrade] = None

        self._buy_lock = asyncio.Lock()
        self._sell_lock = asyncio.Lock()
        self._loop = asyncio.get_event_loop()

        self._buy_exit_in_progress = False
        self._sell_exit_in_progress = False

        # ── Shoonya WebSocket Tick Cache ──────────────────────────────────────
        # Keyed by "NFO|{token}" — populated by the WS callback in main_swarm.
        # Used as the PRIMARY option price source for ALL SL/TSL/target loops.
        self.shoonya_tick_cache: Dict[str, Dict] = {}

        # All tokens subscribed at boot (stored for reconnect re-subscription)
        self._subscribed_tokens: list = []
        self._expiry_str: str = ""

        # ── Pre-loaded Symbol Master Cache ────────────────────────────────────
        self._symbol_cache: Dict = {}
        self._load_symbol_master()

        # ── Connection state ──────────────────────────────────────────────────
        self._last_heartbeat: float = 0.0
        self._ws_running: bool = False

        # Placement safety flags to prevent concurrent order submissions
        self._buy_placement_in_progress = False
        self._sell_placement_in_progress = False

    def restore_active_order_state(self) -> None:
        """Restores real order variables if an active open position was loaded from previous session."""
        if not bot_config.REAL_TRADING_ENABLED:
            logger.info("RealTrader.restore_active_order_state: REAL_TRADING_ENABLED is False — skipping restore.")
            return

        if self.paper_trader:
            if self.paper_trader.buy_trade and self.paper_trader.buy_trade.real_order_id:
                oid = self.paper_trader.buy_trade.real_order_id
                fill = self.paper_trader.buy_trade.real_fill_price
                self._buy_order_id = oid
                bot_config.LAST_BUY_ORDER_ID = oid
                bot_config.LAST_BUY_FILL_PRICE = fill
                self.buy_trade = copy.copy(self.paper_trader.buy_trade)
                self._buy_poll_task = asyncio.create_task(self._poll_buy_exit())
                logger.info("✓ Restored open BUY position order tracking state. ID=%s, Fill=%s", oid, f"{fill:.2f}" if fill is not None else "N/A")

            if self.paper_trader.sell_trade and self.paper_trader.sell_trade.real_order_id:
                oid = self.paper_trader.sell_trade.real_order_id
                fill = self.paper_trader.sell_trade.real_fill_price
                self._sell_order_id = oid
                bot_config.LAST_SELL_ORDER_ID = oid
                bot_config.LAST_SELL_FILL_PRICE = fill
                self.sell_trade = copy.copy(self.paper_trader.sell_trade)
                self._sell_poll_task = asyncio.create_task(self._poll_sell_exit())
                logger.info("✓ Restored open SELL position order tracking state. ID=%s, Fill=%s", oid, f"{fill:.2f}" if fill is not None else "N/A")

    # ── Symbol Master ─────────────────────────────────────────────────────────

    def _load_symbol_master(self):
        """
        Pre-loads NIFTY options and futures from local NFO_symbols.txt into
        memory for sub-microsecond symbol -> token lookup.
        """
        symbol_file = "NFO_symbols.txt"
        if not os.path.exists(symbol_file):
            logger.warning("'%s' not found. Shoonya LTP lookup will be unavailable.", symbol_file)
            return

        try:
            t0 = time.perf_counter()
            with open(symbol_file, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    symbol     = row.get('Symbol')
                    instrument = row.get('Instrument')
                    if symbol != 'NIFTY' or instrument not in ('OPTIDX', 'FUTIDX'):
                        continue
                    expiry   = row['Expiry'].upper()
                    opt_type = row.get('OptionType', '')
                    if instrument == 'OPTIDX':
                        strike = int(round(float(row['StrikePrice'])))
                        key = (strike, opt_type, expiry)
                        self._symbol_cache[key] = {
                            'tsym':     row['TradingSymbol'],
                            'token':    row['Token'],
                            'token_key': f"NFO|{row['Token']}",
                            'lot_size': int(row['LotSize']),
                        }
                    elif instrument == 'FUTIDX':
                        key = ('FUT', expiry)
                        self._symbol_cache[key] = {
                            'tsym':     row['TradingSymbol'],
                            'token':    row['Token'],
                            'lot_size': int(row['LotSize']),
                        }
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            logger.info("✓ Symbol master loaded: %d contracts in %.1fms", len(self._symbol_cache), elapsed_ms)
        except Exception as e:
            logger.error("Error loading symbol master: %s", e)

    # ── Session / Login ───────────────────────────────────────────────────────

    def login(self) -> bool:
        """
        Validates / refreshes Shoonya OAuth session token and injects it.
        Strategy:
          1. Load token from cred.yml and inject it.
          2. Validate via get_limits() REST call.
          3. If valid -> done (fast path, no Selenium).
          4. If expired -> call check_and_refresh_token (launches Selenium OAuth flow).
        Safe to call from any thread.
        """
        if self.api is None:
            logger.error("Shoonya API wrapper unavailable.")
            return False

        try:
            with open(CRED_PATH, 'r') as f:
                cred = yaml.safe_load(f) or {}

            token      = str(cred.get('Access_token', '')).strip()
            uid        = str(cred.get('UID') or cred.get('userid', '')).strip()
            account_id = str(cred.get('Account_ID') or uid).strip()

            # Fast path: inject existing token and validate
            if token and uid:
                self.api.injectOAuthHeader(token, uid, account_id)
                try:
                    res = self.api.get_limits()
                    if res and isinstance(res, dict) and res.get('stat') == 'Ok':
                        bot_config.SHOONYA_CONNECTED  = True
                        bot_config.SHOONYA_SUPERTOKEN = token
                        bot_config.SHOONYA_USER_ID    = uid
                        bot_config.SHOONYA_ACCOUNT_ID = account_id
                        logger.info("✓ Shoonya session valid (existing token). uid=%s", uid)
                        return True
                    else:
                        logger.info("Token expired or invalid. Launching OAuth re-login...")
                except Exception as e:
                    logger.warning("Token validation call failed (%s). Launching OAuth re-login...", e)
            else:
                logger.info("No token in cred.yml. Launching OAuth re-login...")

            # Slow path: Selenium headless OAuth login
            self.api.check_and_refresh_token(CRED_PATH)

            with open(CRED_PATH, 'r') as f:
                cred = yaml.safe_load(f) or {}

            token      = str(cred.get('Access_token', '')).strip()
            uid        = str(cred.get('UID') or cred.get('userid', '')).strip()
            account_id = str(cred.get('Account_ID') or uid).strip()

            if token and uid:
                self.api.injectOAuthHeader(token, uid, account_id)
                bot_config.SHOONYA_CONNECTED  = True
                bot_config.SHOONYA_SUPERTOKEN = token
                bot_config.SHOONYA_USER_ID    = uid
                bot_config.SHOONYA_ACCOUNT_ID = account_id
                logger.info("✓ Shoonya session refreshed via OAuth. uid=%s", uid)
                return True

            logger.error("Token validation failed — token or uid missing after refresh.")
            bot_config.SHOONYA_CONNECTED = False
            return False

        except Exception as e:
            logger.exception("Login sequence exception: %s", e)
            bot_config.SHOONYA_CONNECTED = False
            return False

    def update_supertoken(self, token: str, uid: str, actid: str) -> bool:
        """Hot-reload session token (e.g. from dashboard paste)."""
        if self.api is None:
            return False
        self.api.injectOAuthHeader(token, uid, actid)
        bot_config.SHOONYA_CONNECTED = True
        return True

    def _on_ws_close(self) -> None:
        logger.warning("Shoonya WebSocket disconnected (close callback).")
        self._ws_running = False

    def _on_ws_error(self, error) -> None:
        logger.error("Shoonya WebSocket error: %s", error)
        self._ws_running = False

    # ── Shoonya WS Tick Cache — LTP Accessors ────────────────────────────────

    def on_tick(self, msg: dict):
        """
        WebSocket tick callback — called by Shoonya WS thread on every tick.
        Stores latest ltp keyed by 'e|tk' (exchange|token).
        GIL-safe dict write; never raises.
        """
        try:
            exchange = msg.get('e', 'NFO')
            token    = msg.get('tk', '')
            ltp_raw  = msg.get('lp') or msg.get('ltp')
            if token and ltp_raw is not None:
                key = f"{exchange}|{token}"
                self.shoonya_tick_cache[key] = {
                    'ltp': float(ltp_raw),
                    'ts':  time.monotonic(),
                }
        except Exception:
            pass

    def _get_shoonya_token_key(self, strike: int, opt_type: str, expiry_override: Optional[datetime.date] = None) -> Optional[str]:
        """Returns 'NFO|{token}' for a given strike+option_type using current expiry or override."""
        if expiry_override:
            expiry_str = expiry_override.strftime('%d-%b-%Y').upper()
        else:
            if not self._expiry_str:
                exp = self.resolver.options_expiry
                if not exp:
                    return None
                self._expiry_str = exp.strftime('%d-%b-%Y').upper()
            expiry_str = self._expiry_str
        
        entry = self._symbol_cache.get((strike, opt_type, expiry_str))
        if entry:
            return entry.get('token_key')
        return None

    def subscribe_dynamic(self, strike: int, opt_type: str) -> None:
        """
        Subscribe a new strike/opt_type token to the live Shoonya WebSocket.
        Called by paper_trader when entering a new trade on an unsubscribed strike.
        Adds the token to _subscribed_tokens so reconnect re-subscribes it.
        """
        if self.api is None or not self._ws_running:
            return
        token_key = self._get_shoonya_token_key(strike, opt_type)
        if not token_key:
            logger.warning("subscribe_dynamic: No token found for strike=%s opt_type=%s", strike, opt_type)
            return
        if token_key not in self._subscribed_tokens:
            self._subscribed_tokens.append(token_key)
        try:
            self.api.subscribe(token_key, feed_type='t')
            logger.debug("subscribe_dynamic: subscribed %s", token_key)
        except Exception as e:
            logger.warning("subscribe_dynamic failed for %s: %s", token_key, e)


    def _get_shoonya_ltp(self, strike: int, opt_type: str, expiry_override: Optional[datetime.date] = None) -> Optional[float]:
        """
        PRIMARY option LTP source — microsecond lookup from Shoonya tick cache.
        Returns None if no tick received yet or tick is too stale (>60s).
        Caller falls back to Upstox WS cache then REST.
        """
        key = self._get_shoonya_token_key(strike, opt_type, expiry_override)
        if not key:
            return None
        entry = self.shoonya_tick_cache.get(key)
        if entry:
            age = time.monotonic() - entry['ts']
            if age < 60.0:
                return entry['ltp']
        return None

    async def _get_shoonya_rest_ltp(self, strike: int, opt_type: str, expiry_override: Optional[datetime.date] = None) -> Optional[float]:
        """Fetch option LTP via Shoonya REST API. Safe to call from asyncio."""
        token_key = self._get_shoonya_token_key(strike, opt_type, expiry_override)
        if not token_key:
            return None
        token = token_key.split('|')[1]
        
        loop = asyncio.get_event_loop()
        try:
            def _call():
                return self.api.get_quotes(exchange='NFO', token=token)
            res = await loop.run_in_executor(None, _call)
            if res and isinstance(res, dict) and res.get('stat') == 'Ok':
                ltp = float(res.get('lp', 0.0))
                if ltp > 0:
                    # Feed the REST price into WebSocket cache so next checks can hit cache
                    self.shoonya_tick_cache[token_key] = {
                        'ltp': ltp,
                        'ts': time.monotonic()
                    }
                    return ltp
        except Exception as e:
            logger.warning("Failed to fetch Shoonya REST quote for token %s: %s", token, e)
        return None

    def _get_shoonya_symbol(self, strike: int, opt_type: str, expiry_override: Optional[datetime.date] = None) -> Optional[str]:
        """Returns TradingSymbol (e.g. NIFTY28JUL26C23850) for order placement."""
        exp = expiry_override or self.resolver.options_expiry
        if not exp:
            return None
        expiry_str = exp.strftime('%d-%b-%Y').upper()
        entry = self._symbol_cache.get((strike, opt_type, expiry_str))
        if entry:
            return entry['tsym']
        # Fallback: generate candidate symbol
        cp  = "C" if opt_type == "CE" else "P"
        dd  = f"{exp.day:02d}"
        mon = exp.strftime('%b').upper()
        yy  = str(exp.year)[2:]
        sym = f"NIFTY{dd}{mon}{yy}{cp}{strike}"
        logger.warning("Symbol not in cache; using fallback candidate: %s", sym)
        return sym

    # ── Order Helpers ─────────────────────────────────────────────────────────

    def _round_tick(self, price: float) -> float:
        return round(round(price / self.TICK_SIZE) * self.TICK_SIZE, 2)

    def _aggressive_limit(self, ltp: float, buying: bool) -> float:
        buffer = max(0.50, ltp * 0.005)
        raw    = ltp + buffer if buying else ltp - buffer
        return self._round_tick(max(raw, self.TICK_SIZE))

    async def _get_ltp_for_order(self, instrument_key: str,
                                  strike: Optional[int] = None,
                                  opt_type: Optional[str] = None,
                                  trading_expiry: Optional[datetime.date] = None) -> float:
        """
        LTP resolver for order placement and exit confirmation.
        Strictly resolves from Shoonya sources (WebSocket or REST API) to guarantee price accuracy.
        Does not fall back to Upstox cache to avoid order price discrepancies.
        """
        # 1. Shoonya WS tick cache
        if strike is not None and opt_type is not None:
            ltp = self._get_shoonya_ltp(strike, opt_type, trading_expiry)
            if ltp and ltp > 0:
                return ltp

            # 2. Shoonya REST API fallback
            try:
                rest_ltp = await self._get_shoonya_rest_ltp(strike, opt_type, trading_expiry)
                if rest_ltp and rest_ltp > 0:
                    return rest_ltp
            except Exception:
                pass

        return 0.0

    async def _place_and_confirm(
        self,
        instrument_key: str,
        shoonya_sym: str,
        buy_or_sell: str,
        qty: int,
        remarks: str,
        strike: Optional[int] = None,
        opt_type: Optional[str] = None,
        trading_expiry: Optional[datetime.date] = None,
    ) -> Optional[str]:
        """
        Place LMT order and poll for fill confirmation.
        Uses Shoonya WS LTP as primary price for limit calculation.
        """
        if self.api is None:
            return None

        buying = (buy_or_sell == "B")

        for attempt in range(1, self.MAX_RETRIES + 1):
            ltp = await self._get_ltp_for_order(instrument_key, strike, opt_type, trading_expiry)
            if ltp <= 0:
                await asyncio.sleep(1.0)
                ltp = await self._get_ltp_for_order(instrument_key, strike, opt_type, trading_expiry)
                if ltp <= 0:
                    logger.warning("Attempt %d: No LTP for %s (all sources dry).", attempt, shoonya_sym)
                    continue

            limit_price = self._aggressive_limit(ltp, buying)
            logger.info(
                "Order %d/%d: %s %s Qty:%d LMT:%.2f (ltp=%.2f)",
                attempt, self.MAX_RETRIES, buy_or_sell, shoonya_sym, qty, limit_price, ltp,
            )

            try:
                ret = self.api.place_order(
                    buy_or_sell=buy_or_sell,
                    product_type=self.PRODUCT_TYPE,
                    exchange=self.EXCHANGE,
                    tradingsymbol=shoonya_sym,
                    quantity=qty,
                    discloseqty=0,
                    price_type="LMT",
                    price=limit_price,
                    trigger_price=0,
                    retention=self.RETENTION,
                    remarks=remarks,
                )
            except Exception as e:
                logger.error("place_order exception (attempt %d): %s", attempt, e)
                await asyncio.sleep(0.5)
                continue

            if not ret or (isinstance(ret, dict) and ret.get("stat") != "Ok"):
                err = ret.get("emsg", str(ret)) if isinstance(ret, dict) else str(ret)
                bot_config.LAST_ORDER_STATUS = f"REJECTED ({attempt}): {err}"
                logger.warning("Order rejected (attempt %d): %s", attempt, err)
                await asyncio.sleep(0.5)
                continue

            order_id = ret.get("norenordno") if isinstance(ret, dict) else str(ret)
            bot_config.LAST_ORDER_STATUS = f"PENDING: {order_id}"

            # Poll for fill confirmation
            deadline = time.monotonic() + self.CONFIRM_TIMEOUT_S
            filled   = False
            rejected_or_cancelled = False

            while time.monotonic() < deadline:
                await asyncio.sleep(self.CONFIRM_POLL_INTERVAL)
                try:
                    history = self.api.single_order_history(orderno=order_id)
                except Exception:
                    continue

                if not history:
                    continue

                records = history if isinstance(history, list) else [history]
                latest  = records[0] if records else {}
                status  = str(latest.get("status", "")).upper()

                if status == "COMPLETE":
                    fill_price = float(latest.get("avgprc", limit_price) or limit_price)
                    bot_config.LAST_ORDER_STATUS = f"FILLED: {order_id} @ {fill_price:.2f}"
                    logger.info("✓ Order FILLED: %s @ %.2f", order_id, fill_price)
                    filled = True
                    return order_id

                if status in ("REJECTED", "CANCELLED"):
                    bot_config.LAST_ORDER_STATUS = f"{status}: {order_id}"
                    logger.warning("Order %s: %s", status, order_id)
                    rejected_or_cancelled = True
                    break

            if not filled and not rejected_or_cancelled:
                try:
                    self.api.cancel_order(order_id)
                    logger.warning("Order %s timed out; cancelled.", order_id)
                except Exception:
                    pass
                await asyncio.sleep(0.25)

        # Exhausted retries — orphan alert
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        bot_config.ORPHAN_POSITIONS.append({"symbol": shoonya_sym, "side": "BUY" if buying else "SELL", "time": now_str})
        bot_config.LAST_ORDER_STATUS = f"⚠️ ORPHAN: {shoonya_sym}"
        logger.error("⚠ ORPHAN position: %s", shoonya_sym)
        return None

    # ── Direct Entry (bypasses paper_trader poll lag) ─────────────────────────

    async def enter_trade_direct(self, verdict, index_ltp: float, state_cache: dict) -> None:
        """
        Called immediately when paper_trader.enter_trade() returns True.
        Places a real Shoonya order without waiting for monitor_loop
        to detect the paper_trader state transition.

        Guards:
          - REAL_TRADING_ENABLED must be True
          - For SELL: OPTION_SELLING_ENABLED must also be True
          - Skips if a matching real order is already live
        """
    # ── Parallel Trade Engine (Simultaneous Verdict Processing) ────────────────

    @property
    def has_active_buy(self) -> bool:
        return self.buy_trade is not None

    @property
    def has_active_sell(self) -> bool:
        return self.sell_trade is not None

    async def enter_trade(self, verdict, index_ltp: float, state_cache: Dict, trading_expiry: Optional[datetime.date] = None) -> bool:
        """
        Concurrently called verdict entry signal handler.
        Tracks active trades in-memory and executes broker order if REAL_TRADING_ENABLED is True.
        """
        if not bot_config.REAL_TRADING_ENABLED:
            logger.debug("RealTrader.enter_trade: REAL_TRADING_ENABLED is False — ignoring signal.")
            return False

        action = verdict.action if hasattr(verdict, 'action') else None
        if not action or action == "NO_TRADE":
            return False

        if verdict.trade_type == "BUY":
            return await self._enter_buy_real(verdict, index_ltp, state_cache, trading_expiry)
        elif verdict.trade_type == "SELL":
            return await self._enter_sell_real(verdict, index_ltp, state_cache, trading_expiry)
        return False

    async def _enter_buy_real(self, verdict, index_ltp: float, state_cache: Dict, trading_expiry: Optional[datetime.date] = None) -> bool:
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
                # Dynamic Subscription check
                if strike not in self.resolver.subscribed_strikes:
                    ce_key = self.resolver.get_option_key_for_expiry(strike, "CE", trading_expiry)
                    pe_key = self.resolver.get_option_key_for_expiry(strike, "PE", trading_expiry)
                    if ce_key and pe_key:
                        logger.info(f"RealTrader: Target BUY strike {strike} is outside ATM±5. Dynamic WS subscription...")
                        if self.paper_trader and self.paper_trader.ws_engine:
                            subscribed = await self.paper_trader.ws_engine.subscribe([ce_key, pe_key], mode="full_d30")
                            if subscribed:
                                self.resolver.subscribed_strikes.add(strike)
                                if self.paper_trader.shoonya_sub_func:
                                    self.paper_trader.shoonya_sub_func(strike, "CE")
                                    self.paper_trader.shoonya_sub_func(strike, "PE")
                                logger.info(f"RealTrader: Subscribed dynamically to strike {strike}. Waiting 1s...")
                                await asyncio.sleep(1.0)
                            else:
                                continue
                        else:
                            continue
                    else:
                        continue

                key = self.resolver.get_option_key_for_expiry(strike, verdict.option_type, trading_expiry)
                if not key:
                    continue

                # Fetch LTP prioritizing Shoonya WS cache
                entry_price = 0.0
                shoonya_ltp = self._get_shoonya_ltp(strike, verdict.option_type, trading_expiry)
                if shoonya_ltp and shoonya_ltp > 0:
                    entry_price = shoonya_ltp

                if entry_price <= 0:
                    try:
                        shoonya_rest_ltp = await self._get_shoonya_rest_ltp(strike, verdict.option_type, trading_expiry)
                        if shoonya_rest_ltp and shoonya_rest_ltp > 0:
                            entry_price = shoonya_rest_ltp
                    except Exception:
                        pass

                if entry_price <= 0:
                    cached = state_cache.get(key, {})
                    entry_price = float(cached.get("ltp", 0))
                    if entry_price <= 0:
                        entry_price = await self.paper_trader._fetch_ltp(key)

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

                    logger.info(f"🎯 REAL BUY ENTRY: {verdict.option_type} {strike} @ {entry_price:.2f}")

                    self._buy_poll_task = asyncio.create_task(self._poll_buy_exit())

                    asyncio.create_task(self._direct_buy_entry_real(strike, verdict.option_type, key, trading_expiry))
                    return True

            logger.warning(f"RealTrader: BUY entry failed: no valid strike near ATM={atm}")
            return False

    async def _enter_sell_real(self, verdict, index_ltp: float, state_cache: Dict, trading_expiry: Optional[datetime.date] = None) -> bool:
        if trading_expiry is None:
            trading_expiry = self.resolver.get_trading_expiry()

        async with self._sell_lock:
            if self.sell_trade:
                return False

            if not bot_config.OPTION_SELLING_ENABLED:
                logger.debug("RealTrader: Option selling is disabled in config.")
                return False

            atm = round(index_ltp / 50) * 50
            direction_mult = -1 if verdict.option_type == "PE" else 1

            for offset in range(2, 6):
                strike = atm + direction_mult * offset * 50
                # Dynamic Subscription check
                if strike not in self.resolver.subscribed_strikes:
                    ce_key = self.resolver.get_option_key_for_expiry(strike, "CE", trading_expiry)
                    pe_key = self.resolver.get_option_key_for_expiry(strike, "PE", trading_expiry)
                    if ce_key and pe_key:
                        logger.info(f"RealTrader: Target SELL strike {strike} is outside ATM±5. Dynamic WS subscription...")
                        if self.paper_trader and self.paper_trader.ws_engine:
                            subscribed = await self.paper_trader.ws_engine.subscribe([ce_key, pe_key], mode="full_d30")
                            if subscribed:
                                self.resolver.subscribed_strikes.add(strike)
                                if self.paper_trader.shoonya_sub_func:
                                    self.paper_trader.shoonya_sub_func(strike, "CE")
                                    self.paper_trader.shoonya_sub_func(strike, "PE")
                                logger.info(f"RealTrader: Subscribed dynamically to strike {strike}. Waiting 1s...")
                                await asyncio.sleep(1.0)
                            else:
                                continue
                        else:
                            continue
                    else:
                        continue

                key = self.resolver.get_option_key_for_expiry(strike, verdict.option_type, trading_expiry)
                if not key:
                    continue

                # Get premium
                premium = 0.0
                shoonya_ltp = self._get_shoonya_ltp(strike, verdict.option_type, trading_expiry)
                if shoonya_ltp and shoonya_ltp > 0:
                    premium = shoonya_ltp

                if premium <= 0:
                    try:
                        shoonya_rest_ltp = await self._get_shoonya_rest_ltp(strike, verdict.option_type, trading_expiry)
                        if shoonya_rest_ltp and shoonya_rest_ltp > 0:
                            premium = shoonya_rest_ltp
                    except Exception:
                        pass

                if premium <= 0:
                    cached = state_cache.get(key, {})
                    premium = float(cached.get("ltp", 0))
                    if premium <= 0:
                        premium = await self.paper_trader._fetch_ltp(key)

                if premium is None or premium <= 0:
                    continue

                if premium > self.paper_trader.SELL_PREMIUM_MAX:
                    continue
                if premium < self.paper_trader.SELL_PREMIUM_MIN:
                    break  # Further OTM will be cheaper

                if self.paper_trader.SELL_PREMIUM_MIN <= premium <= self.paper_trader.SELL_PREMIUM_MAX:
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

                    logger.info(f"🎯 REAL SELL ENTRY: {verdict.option_type} {strike} @ {premium:.2f}")

                    self._sell_poll_task = asyncio.create_task(self._poll_sell_exit())

                    asyncio.create_task(self._direct_sell_entry_real(strike, verdict.option_type, key, trading_expiry))
                    return True

            logger.warning(f"RealTrader: SELL entry failed: no viable OTM strike")
            return False

        return False

    async def _direct_buy_entry_real(self, strike: int, opt_type: str, instr_key: str, trading_expiry: Optional[datetime.date] = None) -> None:
        self._buy_placement_in_progress = True
        try:
            shoonya_sym = self._get_shoonya_symbol(strike, opt_type, trading_expiry)
            if not shoonya_sym:
                logger.error("direct_buy_entry: could not resolve Shoonya symbol.")
                return

            logger.info("📡 DIRECT REAL BUY → Shoonya: %s strike=%s", shoonya_sym, strike)
            order_id = await self._place_and_confirm(
                instrument_key=instr_key,
                shoonya_sym=shoonya_sym,
                buy_or_sell="B",
                qty=self.resolver.lot_size,
                remarks="swarm_direct_buy",
                strike=strike,
                opt_type=opt_type,
                trading_expiry=trading_expiry,
            )

            if order_id:
                self._buy_order_id = order_id
                bot_config.LAST_BUY_ORDER_ID = order_id
                try:
                    fill = float(bot_config.LAST_ORDER_STATUS.split("@")[1].strip())
                    bot_config.LAST_BUY_FILL_PRICE = fill
                except Exception:
                    fill = self.buy_trade.entry_price if self.buy_trade else 0.0
                    bot_config.LAST_BUY_FILL_PRICE = fill

                # Synchronize entry prices
                if self.buy_trade:
                    self.buy_trade.real_order_id = order_id
                    self.buy_trade.real_fill_price = fill
                    self.buy_trade.entry_price = fill
                if self.paper_trader and self.paper_trader.buy_trade:
                    self.paper_trader.buy_trade.real_order_id = order_id
                    self.paper_trader.buy_trade.real_fill_price = fill
                    self.paper_trader.buy_trade.entry_price = fill
                    self.paper_trader._save_active_trades()
        except Exception as e:
            logger.error("Error placing direct buy entry: %s", e)
        finally:
            self._buy_placement_in_progress = False

    async def _direct_sell_entry_real(self, strike: int, opt_type: str, instr_key: str, trading_expiry: Optional[datetime.date] = None) -> None:
        self._sell_placement_in_progress = True
        try:
            shoonya_sym = self._get_shoonya_symbol(strike, opt_type, trading_expiry)
            if not shoonya_sym:
                logger.error("direct_sell_entry: could not resolve Shoonya symbol.")
                return

            logger.info("📡 DIRECT REAL SELL → Shoonya: %s strike=%s", shoonya_sym, strike)
            order_id = await self._place_and_confirm(
                instrument_key=instr_key,
                shoonya_sym=shoonya_sym,
                buy_or_sell="S",
                qty=self.resolver.lot_size,
                remarks="swarm_direct_sell",
                strike=strike,
                opt_type=opt_type,
                trading_expiry=trading_expiry,
            )

            if order_id:
                self._sell_order_id = order_id
                bot_config.LAST_SELL_ORDER_ID = order_id
                try:
                    fill = float(bot_config.LAST_ORDER_STATUS.split("@")[1].strip())
                    bot_config.LAST_SELL_FILL_PRICE = fill
                except Exception:
                    fill = self.sell_trade.entry_price if self.sell_trade else 0.0
                    bot_config.LAST_SELL_FILL_PRICE = fill

                if self.sell_trade:
                    self.sell_trade.real_order_id = order_id
                    self.sell_trade.real_fill_price = fill
                    self.sell_trade.entry_price = fill
                if self.paper_trader and self.paper_trader.sell_trade:
                    self.paper_trader.sell_trade.real_order_id = order_id
                    self.paper_trader.sell_trade.real_fill_price = fill
                    self.paper_trader.sell_trade.entry_price = fill
                    self.paper_trader._save_active_trades()
        finally:
            self._sell_placement_in_progress = False

    # ── Parallel Exit Loops (Pin-to-Pin matching PaperTrader) ──────────────────

    async def _get_exit_ltp(self, instrument_key: str, strike: int, opt_type: str) -> Optional[float]:
        """
        Resolves the exit LTP for real position monitoring.
        Strictly uses Shoonya WebSocket tick cache or Shoonya REST fallback.
        Does not use Upstox sources to prevent exit price discrepancies.
        """
        # 1. Shoonya WebSocket tick cache
        ltp = self._get_shoonya_ltp(strike, opt_type)
        if ltp and ltp > 0:
            return ltp

        # 2. Shoonya REST API fallback
        try:
            rest_ltp = await self._get_shoonya_rest_ltp(strike, opt_type)
            if rest_ltp and rest_ltp > 0:
                return rest_ltp
        except Exception:
            pass

        return None

    async def _poll_buy_exit(self):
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
                    logger.critical("REAL BUY: 60s price blindness. Force exit.")
                    await self._exit_buy(trade.peak, "Price_Unrecoverable")
                    break
                continue
            consecutive_failures = 0

            if ltp > trade.peak:
                trade.peak = ltp

            sl_price = trade.entry_price * (1 - self.paper_trader.BUY_HARD_SL_PCT)
            if ltp <= sl_price:
                await self._exit_buy(ltp, f"Hard_SL @ {ltp:.2f} (SL={sl_price:.2f})")
                break

            gain_pct = (ltp - trade.entry_price) / trade.entry_price
            if gain_pct >= self.paper_trader.BUY_TRAIL_ACTIVATE_PCT:
                tsl = trade.peak * (1 - self.paper_trader.BUY_TRAIL_DISTANCE_PCT)
                if trade.trailing_sl is None or tsl > trade.trailing_sl:
                    trade.trailing_sl = tsl
                if ltp <= trade.trailing_sl:
                    await self._exit_buy(ltp, f"TSL @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break

            now_t = datetime.now(IST).strftime("%H:%M:%S")
            if now_t >= self.paper_trader.BUY_FORCE_EXIT_TIME:
                await self._exit_buy(ltp, "Force_Exit_1520")
                break

    async def _poll_sell_exit(self):
        consecutive_failures = 0
        _lock_expiry_reset_done = False

        while self.sell_trade:
            await asyncio.sleep(3.0)
            trade = self.sell_trade
            if not trade:
                break

            ltp = await self._get_exit_ltp(trade.instrument_key, trade.strike_price, trade.option_type)
            if ltp is None or ltp == 0:
                consecutive_failures += 1
                if consecutive_failures >= 20:
                    logger.critical("REAL SELL: 60s price blindness. Force exit.")
                    await self._exit_sell(trade.trough, "Price_Unrecoverable")
                    break
                continue
            consecutive_failures = 0

            entry = trade.entry_price
            time_in_trade = (datetime.now(IST) - trade.entry_time).total_seconds()
            locked = time_in_trade < self.paper_trader.SELL_MIN_HOLD_SECONDS

            if locked:
                if ltp < trade.trough:
                    trade.trough = ltp
                catastrophic_sl = entry * (1 + self.paper_trader.SELL_CATASTROPHIC_SL_PCT)
                if ltp >= catastrophic_sl:
                    await self._exit_sell(ltp, f"Catastrophic_SL_Lock @ {ltp:.2f} (>{catastrophic_sl:.2f})")
                    break
                continue

            if not _lock_expiry_reset_done:
                _lock_expiry_reset_done = True
                if trade.trough < entry:
                    old_trough = trade.trough
                    trade.trough = entry
                    logger.info("⚙ REAL SELL lock expired: trough reset %.2f → %.2f", old_trough, entry)

            if ltp < trade.trough:
                trade.trough = ltp
            trough = trade.trough
            profit_pct = (entry - trough) / entry

            if profit_pct >= self.paper_trader.SELL_PHASE5_TARGET_PCT:
                await self._exit_sell(ltp, f"Target_50% @ {ltp:.2f}")
                break

            if profit_pct >= 0.30:
                tsl = round(trough * (1 + self.paper_trader.SELL_PHASE4_TRAIL_PCT), 2)
                if trade.trailing_sl is None or tsl < trade.trailing_sl:
                    trade.trailing_sl = tsl
                if ltp >= trade.trailing_sl:
                    await self._exit_sell(ltp, f"TSL_P4 @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break
            else:
                tsl = round(trough * (1 + self.paper_trader.SELL_PHASE3_TRAIL_PCT), 2)
                if trade.trailing_sl is None or tsl < trade.trailing_sl:
                    trade.trailing_sl = tsl
                if ltp >= trade.trailing_sl:
                    await self._exit_sell(ltp, f"TSL_P3 @ {ltp:.2f} (Trail={trade.trailing_sl:.2f})")
                    break

            now_t = datetime.now(IST).strftime("%H:%M:%S")
            if now_t >= self.paper_trader.SELL_FORCE_EXIT_TIME:
                await self._exit_sell(ltp, "Force_Exit_1525")
                break

    async def check_buy_reversal(self, net_score: int, group_directions: list):
        trade = self.buy_trade
        if not trade:
            return

        adverse = False
        if trade.direction == "BULL" and net_score <= -self.paper_trader.REVERSAL_MIN_SCORE:
            bear_count = sum(1 for d in group_directions if d == "BEAR")
            if bear_count >= 3:
                adverse = True
        elif trade.direction == "BEAR" and net_score >= self.paper_trader.REVERSAL_MIN_SCORE:
            bull_count = sum(1 for d in group_directions if d == "BULL")
            if bull_count >= 3:
                adverse = True

        if adverse:
            trade.reversal_tick_count += 1
            logger.info("⚠ REAL BUY Reversal tick #%d/%d", trade.reversal_tick_count, self.paper_trader.REVERSAL_CONFIRMATION_TICKS)
            if trade.reversal_tick_count >= self.paper_trader.REVERSAL_CONFIRMATION_TICKS:
                ltp = await self._get_exit_ltp(trade.instrument_key, trade.strike_price, trade.option_type)
                await self._exit_buy(ltp or trade.peak, "Signal_Reversal")
        else:
            trade.reversal_tick_count = 0

    async def check_sell_reversal(self, net_score: int, group_directions: list):
        trade = self.sell_trade
        if not trade:
            return

        time_in_trade = (datetime.now(IST) - trade.entry_time).total_seconds()
        if time_in_trade < self.paper_trader.SELL_MIN_HOLD_SECONDS:
            trade.reversal_tick_count = 0
            return

        adverse = False
        if trade.option_type == "PE" and net_score <= -self.paper_trader.REVERSAL_MIN_SCORE:
            bear_count = sum(1 for d in group_directions if d == "BEAR")
            if bear_count >= 3:
                adverse = True
        elif trade.option_type == "CE" and net_score >= self.paper_trader.REVERSAL_MIN_SCORE:
            bull_count = sum(1 for d in group_directions if d == "BULL")
            if bull_count >= 3:
                adverse = True

        if adverse:
            trade.reversal_tick_count += 1
            logger.info("⚠ REAL SELL Reversal tick #%d/%d", trade.reversal_tick_count, self.paper_trader.REVERSAL_CONFIRMATION_TICKS)
            if trade.reversal_tick_count >= self.paper_trader.REVERSAL_CONFIRMATION_TICKS:
                ltp = await self._get_exit_ltp(trade.instrument_key, trade.strike_price, trade.option_type)
                await self._exit_sell(ltp or trade.trough, "Signal_Reversal")
        else:
            trade.reversal_tick_count = 0

    async def _handle_real_buy_exit(self, last_trade) -> None:
        if not self._buy_order_id:
            return

        strike    = last_trade.strike_price
        opt_type  = last_trade.option_type
        instr_key = last_trade.instrument_key

        shoonya_sym = self._get_shoonya_symbol(strike, opt_type)
        if not shoonya_sym:
            return

        logger.info("📡 BUY EXIT → Shoonya: %s", shoonya_sym)

        order_id = await self._place_and_confirm(
            instrument_key=instr_key,
            shoonya_sym=shoonya_sym,
            buy_or_sell="S",
            qty=self.resolver.lot_size,
            remarks="swarm_buy_exit",
            strike=strike,
            opt_type=opt_type,
        )

        if order_id:
            try:
                exit_fill = float(bot_config.LAST_ORDER_STATUS.split("@")[1].strip())
            except Exception:
                exit_fill = await self._get_ltp_for_order(instr_key, strike, opt_type) or last_trade.peak

            entry_fill = bot_config.LAST_BUY_FILL_PRICE or last_trade.entry_price
            pnl = (exit_fill - entry_fill) * self.resolver.lot_size
            self._record_real_pnl(pnl, "BUY")

        self.buy_trade             = None
        self._buy_order_id         = None
        bot_config.LAST_BUY_ORDER_ID   = ""
        bot_config.LAST_BUY_FILL_PRICE = 0.0

    async def _handle_real_sell_exit(self, last_trade) -> None:
        if not self._sell_order_id:
            return

        strike    = last_trade.strike_price
        opt_type  = last_trade.option_type
        instr_key = last_trade.instrument_key

        shoonya_sym = self._get_shoonya_symbol(strike, opt_type)
        if not shoonya_sym:
            return

        logger.info("📡 SELL EXIT → Shoonya: %s", shoonya_sym)

        order_id = await self._place_and_confirm(
            instrument_key=instr_key,
            shoonya_sym=shoonya_sym,
            buy_or_sell="B",
            qty=self.resolver.lot_size,
            remarks="swarm_sell_exit",
            strike=strike,
            opt_type=opt_type,
        )

        if order_id:
            try:
                exit_fill = float(bot_config.LAST_ORDER_STATUS.split("@")[1].strip())
            except Exception:
                exit_fill = await self._get_ltp_for_order(instr_key, strike, opt_type) or last_trade.trough

            entry_fill = bot_config.LAST_SELL_FILL_PRICE or last_trade.entry_price
            pnl = (entry_fill - exit_fill) * self.resolver.lot_size
            self._record_real_pnl(pnl, "SELL")

        self.sell_trade             = None
        self._sell_order_id         = None
        bot_config.LAST_SELL_ORDER_ID   = ""
        bot_config.LAST_SELL_FILL_PRICE = 0.0

    async def _exit_buy(self, exit_price: float, reason: str):
        async with self._buy_lock:
            trade = self.buy_trade
            if not trade:
                return

            if bot_config.REAL_TRADING_ENABLED and self._buy_order_id:
                shoonya_sym = self._get_shoonya_symbol(trade.strike_price, trade.option_type)
                if shoonya_sym:
                    logger.info("📡 REAL BUY EXIT → Shoonya: %s (%s)", shoonya_sym, reason)
                    order_id = await self._place_and_confirm(
                        instrument_key=trade.instrument_key,
                        shoonya_sym=shoonya_sym,
                        buy_or_sell="S",
                        qty=self.resolver.lot_size,
                        remarks="swarm_buy_exit",
                        strike=trade.strike_price,
                        opt_type=trade.option_type,
                    )
                    if order_id:
                        try:
                            exit_fill = float(bot_config.LAST_ORDER_STATUS.split("@")[1].strip())
                        except Exception:
                            exit_fill = exit_price
                        exit_price = exit_fill

                        entry_fill = bot_config.LAST_BUY_FILL_PRICE or trade.entry_price
                        pnl = (exit_fill - entry_fill) * self.resolver.lot_size
                        self._record_real_pnl(pnl, "BUY")

            self.buy_trade = None
            self._buy_order_id = None
            bot_config.LAST_BUY_ORDER_ID = ""
            bot_config.LAST_BUY_FILL_PRICE = 0.0

    async def _exit_sell(self, exit_price: float, reason: str):
        async with self._sell_lock:
            trade = self.sell_trade
            if not trade:
                return

            if bot_config.REAL_TRADING_ENABLED and self._sell_order_id:
                shoonya_sym = self._get_shoonya_symbol(trade.strike_price, trade.option_type)
                if shoonya_sym:
                    logger.info("📡 REAL SELL EXIT → Shoonya: %s (%s)", shoonya_sym, reason)
                    order_id = await self._place_and_confirm(
                        instrument_key=trade.instrument_key,
                        shoonya_sym=shoonya_sym,
                        buy_or_sell="B",
                        qty=self.resolver.lot_size,
                        remarks="swarm_sell_exit",
                        strike=trade.strike_price,
                        opt_type=trade.option_type,
                    )
                    if order_id:
                        try:
                            exit_fill = float(bot_config.LAST_ORDER_STATUS.split("@")[1].strip())
                        except Exception:
                            exit_fill = exit_price
                        exit_price = exit_fill

                        entry_fill = bot_config.LAST_SELL_FILL_PRICE or trade.entry_price
                        pnl = (entry_fill - exit_fill) * self.resolver.lot_size
                        self._record_real_pnl(pnl, "SELL")

            self.sell_trade = None
            self._sell_order_id = None
            bot_config.LAST_SELL_ORDER_ID = ""
            bot_config.LAST_SELL_FILL_PRICE = 0.0

    def on_order_update(self, msg: dict) -> None:
        """
        Receives real-time Shoonya order updates over WebSocket.
        Automatically updates in-memory states and coordinates sync exits.
        """
        if not isinstance(msg, dict) or msg.get('t') != 'om':
            return

        order_id = msg.get('norenordno')
        status = msg.get('status')
        tsym = msg.get('tsym')
        trantype = msg.get('trantype')
        
        fill_price_str = msg.get('flprc') or msg.get('prc')
        try:
            fill_price = float(fill_price_str) if fill_price_str else 0.0
        except Exception:
            fill_price = 0.0

        logger.info("Shoonya WebSocket Order Update: OrderID=%s Status=%s Symbol=%s Tran=%s FillPrice=%.2f",
                    order_id, status, tsym, trantype, fill_price)

        if status == 'COMPLETE':
            # Check if this completed an active entry order
            if self._buy_order_id == order_id:
                if self.buy_trade:
                    self.buy_trade.real_fill_price = fill_price
                    self.buy_trade.entry_price = fill_price
                    logger.info("✓ Real BUY order completed at fill price %.2f via WS.", fill_price)
                if self.paper_trader and self.paper_trader.buy_trade:
                    self.paper_trader.buy_trade.real_fill_price = fill_price
                    self.paper_trader.buy_trade.entry_price = fill_price
                    self.paper_trader._save_active_trades()

            elif self._sell_order_id == order_id:
                if self.sell_trade:
                    self.sell_trade.real_fill_price = fill_price
                    self.sell_trade.entry_price = fill_price
                    logger.info("✓ Real SELL order completed at fill price %.2f via WS.", fill_price)
                if self.paper_trader and self.paper_trader.sell_trade:
                    self.paper_trader.sell_trade.real_fill_price = fill_price
                    self.paper_trader.sell_trade.entry_price = fill_price
                    self.paper_trader._save_active_trades()

            # Check if this matches a manual exit on the terminal
            else:
                # If we have an active BUY position and this is a SELL of the same contract
                if self.buy_trade:
                    trade = self.buy_trade
                    expected_tsym = self._get_shoonya_symbol(trade.strike_price, trade.option_type)
                    if tsym == expected_tsym and trantype == 'S':
                        logger.warning("⚠️ WS order update matches manual exit of active BUY position: %s. Syncing state...", tsym)
                        if self._loop and self._loop.is_running():
                            asyncio.run_coroutine_threadsafe(self._exit_buy(fill_price, "Manual_Exit_Broker"), self._loop)

                # If we have an active SELL position and this is a BUY of the same contract
                if self.sell_trade:
                    trade = self.sell_trade
                    expected_tsym = self._get_shoonya_symbol(trade.strike_price, trade.option_type)
                    if tsym == expected_tsym and trantype == 'B':
                        logger.warning("⚠️ WS order update matches manual exit of active SELL position: %s. Syncing state...", tsym)
                        if self._loop and self._loop.is_running():
                            asyncio.run_coroutine_threadsafe(self._exit_sell(fill_price, "Manual_Exit_Broker"), self._loop)


    def _record_real_pnl(self, pnl: float, trade_type: str) -> None:
        bot_config.SESSION_REAL_TRADES += 1
        bot_config.SESSION_PNL_RS     += pnl
        if pnl > 0:
            bot_config.SESSION_WINS   += 1
        else:
            bot_config.SESSION_LOSSES += 1
        logger.info("Real PnL: %s Rs.%.2f | Session total: Rs.%.2f", trade_type, pnl, bot_config.SESSION_PNL_RS)

    # ── Heartbeat ─────────────────────────────────────────────────────────────

    async def _run_heartbeat(self) -> None:
        """
        Smart heartbeat:
        - When positions are live: get_order_book() to track fills, detect
          orphaned orders, and validate session with rich order data.
        - When idle (no positions): lightweight get_quotes(NSE|26000) ping.
        """
        if self.api is None:
            return

        loop = asyncio.get_event_loop()
        has_positions = bool(self._buy_order_id or self._sell_order_id)

        try:
            if has_positions:
                # Full order book during active trades
                result = await loop.run_in_executor(None, self.api.get_order_book)
                if result is not None:
                    bot_config.SHOONYA_CONNECTED = True
                    # Sync orphan registry from live order book
                    self._sync_orphans_from_order_book(result)
                    logger.debug("Heartbeat (order_book): %d orders", len(result) if isinstance(result, list) else 0)
                else:
                    bot_config.SHOONYA_CONNECTED = False
            else:
                # Lightweight index quote when no positions
                result = await loop.run_in_executor(
                    None, lambda: self.api.get_quotes(exchange='NSE', token='26000')
                )
                if result and isinstance(result, dict) and result.get('stat') == 'Ok':
                    bot_config.SHOONYA_CONNECTED = True
                else:
                    bot_config.SHOONYA_CONNECTED = False

        except Exception as e:
            logger.warning("Heartbeat exception: %s", e)
            bot_config.SHOONYA_CONNECTED = False

    def _sync_orphans_from_order_book(self, order_book: list) -> None:
        """
        Cross-check live order book against our tracked order IDs.
        If a tracked order appears as REJECTED/CANCELLED in the book
        and we haven't already flagged it, add it to ORPHAN_POSITIONS.
        """
        if not isinstance(order_book, list):
            return

        tracked = {}
        if self._buy_order_id:
            tracked[self._buy_order_id] = "BUY"
        if self._sell_order_id:
            tracked[self._sell_order_id] = "SELL"

        if not tracked:
            return

        for order in order_book:
            oid    = order.get("norenordno", "")
            status = str(order.get("status", "")).upper()
            if oid in tracked and status in ("REJECTED", "CANCELLED"):
                sym  = order.get("tsym", oid)
                side = tracked[oid]
                # Only add to orphan list if not already present
                already = any(o.get("symbol") == sym for o in bot_config.ORPHAN_POSITIONS)
                if not already:
                    now_str = datetime.now(IST).strftime("%H:%M:%S")
                    bot_config.ORPHAN_POSITIONS.append({"symbol": sym, "side": side, "time": now_str})
                    logger.error("⚠ Orphan detected from order_book: %s %s %s", side, sym, status)

    # ── WebSocket Keep-alive Loop ─────────────────────────────────────────────

    async def _ws_keepalive_loop(self) -> None:
        """
        Background asyncio task — runs for the entire bot lifetime.
        Every WS_CHECK_INTERVAL seconds:
          1. Runs heartbeat (order_book if positions live, else get_quotes).
          2. If session expired -> login() first.
          3. If WS disconnected -> restart and re-subscribe all tokens.
        """
        logger.info("Shoonya WS keep-alive loop started.")
        await asyncio.sleep(20.0)  # grace period — let boot finish

        while True:
            await asyncio.sleep(self.WS_CHECK_INTERVAL)

            if self.api is None:
                continue

            loop = asyncio.get_event_loop()

            # Run heartbeat
            await self._run_heartbeat()

            # Re-login if session died
            if not bot_config.SHOONYA_CONNECTED:
                logger.warning("Shoonya session appears dead. Attempting re-login...")
                login_ok = await loop.run_in_executor(None, self.login)
                if not login_ok:
                    logger.error("Shoonya re-login failed. Will retry in %ds.", self.WS_CHECK_INTERVAL)
                    continue
                logger.info("Shoonya re-login success. Restarting WebSocket...")

            # Restart WS if not running
            if not self._ws_running and self._subscribed_tokens:
                await self._restart_websocket()

    async def _restart_websocket(self) -> None:
        """Restart Shoonya WS and re-subscribe all tokens from boot sequence."""
        if self.api is None or not self._subscribed_tokens:
            return

        loop = asyncio.get_event_loop()
        logger.info("Restarting Shoonya WebSocket and preparing re-subscriptions...")

        try:
            try:
                await loop.run_in_executor(None, self.api.close_websocket)
            except Exception:
                pass

            await asyncio.sleep(self.WS_RECONNECT_DELAY)

            def _on_restart_open():
                if hasattr(bot_config, 'WS_FILTER') and bot_config.WS_FILTER:
                    bot_config.WS_FILTER.error_count = 0
                try:
                    self.api.subscribe_orders()
                except Exception as e:
                    logger.error(f"Failed to subscribe to order updates on restart: {e}")

                # Re-subscribe all tokens immediately inside the callback upon connection/reconnection
                if self._subscribed_tokens:
                    logger.info("Shoonya WebSocket (re)connected. Re-subscribing to %d tokens...", len(self._subscribed_tokens))
                    for token in self._subscribed_tokens:
                        try:
                            self.api.subscribe(token, feed_type='t')
                        except Exception as e:
                            logger.error(f"Failed to re-subscribe to {token}: {e}")

            def _start():
                self.api.start_websocket(
                    subscribe_callback=self.on_tick,
                    order_update_callback=self.on_order_update,
                    socket_open_callback=_on_restart_open,
                    socket_close_callback=self._on_ws_close,
                    socket_error_callback=self._on_ws_error
                )
            await loop.run_in_executor(None, _start)
            self._ws_running = True
            logger.info("✓ Shoonya WebSocket restart sequence initiated.")
        except Exception as e:
            logger.error("Failed to restart Shoonya WebSocket: %s", e)
            self._ws_running = False

    async def _position_sync_loop(self) -> None:
        """
        Background task running for the bot lifetime.
        Detects if an active position was manually closed on the broker's terminal.
        """
        logger.info("Shoonya broker position sync loop started.")
        while True:
            await asyncio.sleep(5.0)
            if self.api is None or not bot_config.SHOONYA_CONNECTED:
                continue

            has_active = bool(self._buy_order_id or self._sell_order_id)
            if not has_active:
                continue

            try:
                loop = asyncio.get_event_loop()
                positions = await loop.run_in_executor(None, self.api.get_positions)
                
                pos_list = []
                if isinstance(positions, list):
                    pos_list = positions
                elif isinstance(positions, dict) and positions.get('stat') == 'Ok':
                    pos_list = positions.get('position', [])
                elif isinstance(positions, dict) and positions.get('stat') == 'Not_Ok':
                    pos_list = []

                # Build mapping of tsym -> net quantity
                net_qty_map = {}
                for pos in pos_list:
                    tsym = pos.get('tsym', '')
                    if tsym:
                        try:
                            net_qty_map[tsym] = int(pos.get('netqty', 0))
                        except Exception:
                            net_qty_map[tsym] = 0

                # Check active BUY position
                if self._buy_order_id and self.buy_trade:
                    trade = self.buy_trade
                    tsym = self._get_shoonya_symbol(trade.strike_price, trade.option_type)
                    if tsym:
                        net_qty = net_qty_map.get(tsym, 0)
                        if net_qty == 0:
                            logger.warning("⚠️ Detected manual exit of BUY position %s on Shoonya. Syncing state...", tsym)
                            ltp = self._get_shoonya_ltp(trade.strike_price, trade.option_type) or trade.peak
                            await self._exit_buy(ltp, "Manual_Exit_Broker")

                # Check active SELL position
                if self._sell_order_id and self.sell_trade:
                    trade = self.sell_trade
                    tsym = self._get_shoonya_symbol(trade.strike_price, trade.option_type)
                    if tsym:
                        net_qty = net_qty_map.get(tsym, 0)
                        if net_qty == 0:
                            logger.warning("⚠️ Detected manual exit of SELL position %s on Shoonya. Syncing state...", tsym)
                            ltp = self._get_shoonya_ltp(trade.strike_price, trade.option_type) or trade.trough
                            await self._exit_sell(ltp, "Manual_Exit_Broker")

            except Exception as e:
                logger.error("Error in position sync loop: %s", e)

    # ── Monitor Loop (exit signal mirror) ────────────────────────────────────

    async def monitor_loop(self) -> None:
        """No-op monitor loop (RealTrader exits and entries are decoupled from PaperTrader)."""
        logger.info("RealTrader monitor_loop active (decoupled mode).")
        while True:
            await asyncio.sleep(3600)
