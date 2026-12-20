"""
Main Entry Point for Nifty 50 Multi-Segment Swarm Arbitrage Bot
Subscribes to 74 instruments via single Upstox Plus WebSocket (full_d30).
Feeds real-time data to 5 swarm groups (15 agents).
Paper trades options (both BUY and SELL) based on arbitrage detection.
"""

import asyncio
import logging
import os
import platform
import threading
import time
import csv
import datetime
from datetime import datetime, timedelta, timezone, time as dtime
from http.server import HTTPServer, BaseHTTPRequestHandler
from dotenv import load_dotenv

import bot_config
from instrument_resolver import InstrumentResolver
from upstox_websocket_engine import SwarmWebSocketEngine
from data_capture import DataCapture
from swarm_group_1_index import IndexTrackerGroup
from swarm_group_2_futures import FuturesAnalyserGroup
from swarm_group_3_options import OptionsAnalyserGroup
from swarm_group_4_stocks import StockTrackerGroup
from swarm_group_5_arbitrage import ArbitrageScannerGroup
from swarm_group_6_stock_orderflow import StockOrderFlowGroup
from trade_decision_engine import TradeDecisionEngine
from paper_trader import PaperTrader
from memory_manager import SwarmMemoryManager
from realtrade import RealTrader

IST = timezone(timedelta(hours=5, minutes=30))
logging.Formatter.converter = lambda *args: datetime.now(IST).timetuple()
logger = logging.getLogger("SWARM.Main")

# Global state flags to track first-packet printing across connection resets and rewraps
_SHOONYA_PACKET_LOGGED = False
_UPSTOX_PACKET_LOGGED = False

# ---- Health Server (HuggingFace) ----

class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain')
        self.end_headers()
        self.wfile.write(b'NIFTY_SWARM_ACTIVE')
    def log_message(self, fmt, *args):
        pass

def start_health_server(port=7860):
    if platform.system() == "Windows":
        try:
            import subprocess
            kill_cmd = f'for /f "tokens=5" %a in (\'netstat -aon ^| findstr :{port}\') do taskkill /F /PID %a'
            subprocess.run(kill_cmd, shell=True, capture_output=True)
        except:
            pass

    class _HFHandler(_HealthHandler):
        def do_GET(self):
            print(f"[{datetime.now(IST)}] ✓ HuggingFace Health Check Received on port {port}")
            super().do_GET()

    server = HTTPServer(('0.0.0.0', port), _HFHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info(f"✓ Health server ACTIVE on port {port} [Thread: {thread.name}]")
    return server

# ---- Main Controller ----

class SwarmController:
    EVAL_INTERVAL = 3.0  # seconds

    def __init__(self):
        load_dotenv()
        self.access_token = os.environ.get("UPSTOX_ACCESS_TOKEN", "").strip()

        # Core modules
        self.resolver = InstrumentResolver()
        self.ws_engine = SwarmWebSocketEngine(self.access_token)
        self.data_capture = DataCapture(self.resolver)
        self.mem = SwarmMemoryManager()
        self.theta_engine = None

        # Swarm groups
        self.g1 = IndexTrackerGroup()
        self.g2 = FuturesAnalyserGroup()
        self.g3 = OptionsAnalyserGroup()
        self.g4 = StockTrackerGroup()
        self.g5 = ArbitrageScannerGroup()
        self.g6 = StockOrderFlowGroup()

        # Trade modules
        self.decision_engine = TradeDecisionEngine()
        self.paper_trader = None  
        self.real_trader = None

        # Watchdog and diagnostic states
        self._last_index_ltp = None
        self._stale_tick_count = 0
        self._STALE_THRESHOLD = 3   
        self._boot_diag_done = False
        self._off_hours_count = 0   

    async def boot_sequence(self) -> bool:
        """Sequential 6-step initialization."""
        logger.info("=" * 60)
        logger.info("NIFTY 50 SWARM ARBITRAGE BOT — BOOT SEQUENCE")
        logger.info("=" * 60)

        # 1. Database
        logger.info("Boot 1/6: PostgreSQL...")
        if not await self.mem.initialize():
            logger.error("Boot 1 FAILED: Database connection failed.")
            return False

        # 2. Instruments
        logger.info("Boot 2/6: Instrument Resolution...")
        if not await self.resolver.initialize():
            logger.error("Boot 2 FAILED: Instrument resolution failed.")
            return False

        # 3. Fibonacci historical data
        logger.info("Boot 3/6: Fibonacci PDH/PDL...")
        await self.g1.fetch_historical(self.resolver.index_key, self.access_token)

        # 4. Fetch Initial Index LTP via REST
        logger.info("Boot 4/6: Fetching Initial Index LTP via REST...")
        index_ltp = await self.resolver.fetch_index_rest(self.access_token)
        if index_ltp == 0:
            logger.warning("REST LTP failed. Using CSV fallback.")
            index_ltp = self.resolver.index_last_price
        
        if index_ltp == 0:
            logger.error("Boot FAILED: No index LTP available.")
            return False
        logger.info(f"Index Reference Price: {index_ltp}")

        # Initialize paper trader (required before step 5 for real trader assignment)
        self.paper_trader = PaperTrader(
            self.access_token, self.resolver, self.resolver.lot_size,
            self.ws_engine.state_cache, self.ws_engine
        )

        # 5. Shoonya Login, Symbol Resolution, and WebSocket Boot
        logger.info("Boot 5/6: Shoonya API Login & WebSocket Subscription...")
        self.real_trader = RealTrader(self.paper_trader, self.resolver)
        
        # Run Shoonya login
        login_ok = await asyncio.get_event_loop().run_in_executor(None, self.real_trader.login)
        if not login_ok:
            logger.error("Boot 5 FAILED: Shoonya authentication failed.")
            return False

        # Resolve Expiry dates and strikes
        atm_strike = int(round(index_ltp / 50.0) * 50)
        exp = self.resolver.options_expiry
        if not exp:
            logger.error("Boot 5 FAILED: Expiry date not resolved.")
            return False
        expiry_str = exp.strftime('%d-%b-%Y').upper()

        # Calculate monthly expiry for Future contract
        monthly_expiry_str = expiry_str
        try:
            expiries = set()
            with open("NFO_symbols.txt", 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row.get('Symbol') == 'NIFTY' and row.get('Instrument') == 'OPTIDX':
                        expiries.add(row['Expiry'])
            valid_expiries = []
            today_dt = datetime.now(IST).date()
            for exp_val in expiries:
                dt = datetime.strptime(exp_val, '%d-%b-%Y').date()
                if dt >= today_dt:
                    valid_expiries.append(dt)
            valid_expiries.sort()
            by_month = {}
            for d in valid_expiries:
                key = (d.year, d.month)
                if key not in by_month:
                    by_month[key] = []
                by_month[key].append(d)
            first_month_key = sorted(by_month.keys())[0]
            monthly_expiry = max(by_month[first_month_key])
            monthly_expiry_str = monthly_expiry.strftime('%d-%b-%Y').upper()
        except Exception as e:
            logger.error("Failed to parse monthly expiry for Nifty futures: %s", e)

        shoonya_tokens = []
        # A. Index Subscription Token
        shoonya_tokens.append("NSE|26000")
        
        # B. Future Subscription Token
        fut_key = ('FUT', monthly_expiry_str)
        if fut_key in self.real_trader._symbol_cache:
            fut_tok = self.real_trader._symbol_cache[fut_key]['token']
            shoonya_tokens.append(f"NFO|{fut_tok}")
            logger.info(f"Resolved Present Month Future Token: {fut_tok}")
        else:
            logger.warning(f"Could not resolve Nifty Future Token in cache for expiry: {expiry_str}")

        # C. Option Subscription Tokens: ATM +/- 15 strikes (31 strikes CE and PE = 62 contracts)
        resolved_opts = 0
        for i in range(-15, 16):
            strike = atm_strike + i * 50
            for op_type in ('CE', 'PE'):
                op_key = (strike, op_type, expiry_str)
                if op_key in self.real_trader._symbol_cache:
                    op_tok = self.real_trader._symbol_cache[op_key]['token']
                    shoonya_tokens.append(f"NFO|{op_tok}")
                    resolved_opts += 1

        logger.info(f"Resolved {resolved_opts}/62 Option contract tokens for ATM +/- 15 strikes.")

        # Store tokens for reconnect use in _ws_keepalive_loop / boot subscription
        self.real_trader._subscribed_tokens = list(shoonya_tokens)

        # Establish Shoonya WebSocket connection
        # on_shoonya_tick is the unified callback:
        #   - Forwards every tick to real_trader.on_tick() -> shoonya_tick_cache (primary LTP source)
        def on_shoonya_tick(msg):
            # 1. Feed tick into real_trader's live cache
            try:
                self.real_trader.on_tick(msg)
            except Exception:
                pass

            # 2. Log exactly the first data tick packet (fallback check)
            global _SHOONYA_PACKET_LOGGED
            if not _SHOONYA_PACKET_LOGGED:
                if msg:
                    _SHOONYA_PACKET_LOGGED = True
                    print(f"[RAW STREAM DATA - SHOONYA] Tick Received: {msg}")

        # Shoonya library processes socket connection acknowledgement internally
        # and dispatches via socket_open_callback (subscribe_callback is for ticks only)
        def on_shoonya_open():
            global _SHOONYA_PACKET_LOGGED
            if not _SHOONYA_PACKET_LOGGED:
                _SHOONYA_PACKET_LOGGED = True
                print("[RAW STREAM DATA - SHOONYA] Tick Received: {'t': 'ck', 's': 'OK'} (WebSocket connected)")
            
            # Reset error filter count on success
            if hasattr(bot_config, 'WS_FILTER') and bot_config.WS_FILTER:
                bot_config.WS_FILTER.error_count = 0

            try:
                self.real_trader.api.subscribe_orders()
            except Exception as e:
                logger.error(f"Failed to subscribe to order updates: {e}")

            # Auto re-subscribe all tokens on open/reconnect
            if self.real_trader._subscribed_tokens:
                logger.info(f"Shoonya WebSocket (re)connected. Subscribing to {len(self.real_trader._subscribed_tokens)} tokens...")
                for token in self.real_trader._subscribed_tokens:
                    try:
                        self.real_trader.api.subscribe(token, feed_type='t')
                    except Exception as e:
                        logger.error(f"Failed to subscribe to {token} on open: {e}")

        try:
            self.real_trader.api.start_websocket(
                subscribe_callback=on_shoonya_tick,
                order_update_callback=self.real_trader.on_order_update,
                socket_open_callback=on_shoonya_open,
                socket_close_callback=self.real_trader._on_ws_close,
                socket_error_callback=self.real_trader._on_ws_error
            )
            self.real_trader._ws_running = True
            logger.info(f"✓ Shoonya WebSocket connection sequence initiated for {len(shoonya_tokens)} instruments.")
        except Exception as ws_err:
            logger.error(f"Failed to boot Shoonya WebSocket: {ws_err}")
            return False

        # Inject Shoonya LTP getter into paper_trader (primary SL/TSL/target price source)
        self.paper_trader.shoonya_ltp_getter = self.real_trader._get_shoonya_ltp
        self.paper_trader.shoonya_rest_ltp_getter = self.real_trader._get_shoonya_rest_ltp
        self.paper_trader.shoonya_sub_func = self.real_trader.subscribe_dynamic
        logger.info("✓ Shoonya LTP getter and dynamic sub function injected into paper_trader.")

        # Restore any active open positions from the previous session (recovery)
        try:
            self.paper_trader.load_active_trades()
            self.real_trader.restore_active_order_state()
        except Exception as recovery_err:
            logger.error(f"Failed to restore active open positions during recovery: {recovery_err}")

        # 6. Prepare Upstox WebSocket Subscription Keys
        logger.info("Boot 6/6: Preparing Upstox WebSocket Subscription Keys...")
        all_keys = self.resolver.get_all_subscription_keys(index_ltp)
        full_keys = [k for k in all_keys if k.startswith("NSE_EQ")]
        full_d30_keys = [k for k in all_keys if not k.startswith("NSE_EQ")]
        
        self.ws_engine._subscriptions = {
            "full_d30": full_d30_keys,
            "full": full_keys
        }
        
        # Inject custom logger into Upstox ws_engine callback to display exactly the first non-empty packet
        original_callback = self.ws_engine._callback
        async def wrapped_upstox_callback(data):
            global _UPSTOX_PACKET_LOGGED
            if not _UPSTOX_PACKET_LOGGED:
                if isinstance(data, dict) and data.get("feeds"):
                    _UPSTOX_PACKET_LOGGED = True
                    print(f"[RAW STREAM DATA - UPSTOX] Feed Received: {str(data)[:800]}...")
            if original_callback:
                await original_callback(data)
                
        self.ws_engine.set_callback(wrapped_upstox_callback)
        logger.info(f"✓ Upstox target subscriptions resolved: {len(full_d30_keys)} full_d30, {len(full_keys)} full")

        # ── Step 7: Weekday / Expiry awareness check ──────────────────────────────
        now_ist = datetime.now(IST)
        weekday_name = now_ist.strftime("%A").upper()  # e.g. "MONDAY"
        weekday_num = now_ist.weekday()               # 0=Mon ... 6=Sun
        trading_expiry = self.resolver.get_trading_expiry()
        logger.info("=" * 60)
        logger.info(f"📅 TODAY IS: {now_ist.strftime('%d-%m-%Y')} ({weekday_name})")
        logger.info(f"   Current expiry : {self.resolver.current_options_expiry}")
        logger.info(f"   Next expiry    : {self.resolver.next_options_expiry}")
        logger.info(f"   TRADING EXPIRY : {trading_expiry}  ({'NEXT WEEK — theta decay caution' if weekday_num in (0,1) else 'CURRENT WEEK — normal'})")
        logger.info("=" * 60)

        # Initialize Theta Engine if weekday is Mon/Tue
        if weekday_num in (0, 1):
            from theta_engine import ThetaExpiryEngine
            self.theta_engine = ThetaExpiryEngine(
                self.resolver, self.paper_trader, self.real_trader, self.mem
            )
            logger.info("✓ ThetaExpiryEngine initialized for Mon/Tue operation.")

        logger.info("=" * 60)
        logger.info("BOOT COMPLETE — STARTING SWARM SERVICES")
        logger.info("=" * 60)
        return True

    async def evaluation_loop(self):
        """Main swarm evaluation loop — every 3 seconds."""
        logger.info("Evaluation loop active.")
        while True:
            await asyncio.sleep(self.EVAL_INTERVAL)
            now_ist = datetime.now(IST).time()

            if now_ist < dtime(9, 15) or now_ist > dtime(15, 30):
                if now_ist >= dtime(15, 25):
                    if self.paper_trader.has_active_sell:
                        logger.warning("EOD: Force exit SELL")
                        await self.paper_trader.check_sell_reversal(999, ["BULL"]*5)
                if now_ist >= dtime(15, 20):
                    if self.paper_trader.has_active_buy:
                        logger.warning("EOD: Force exit BUY")
                        await self.paper_trader.check_buy_reversal(999, ["BEAR"]*5)
                
                # Only switch to market waiting logs AFTER both first packets are logged
                global _SHOONYA_PACKET_LOGGED, _UPSTOX_PACKET_LOGGED
                if _SHOONYA_PACKET_LOGGED and _UPSTOX_PACKET_LOGGED:
                    if self._off_hours_count % 20 == 0:
                        logger.info(
                            "Waiting for market open. Checking every 60s... "
                            f"Current time: {datetime.now(IST).strftime('%H:%M:%S')}"
                        )
                    self._off_hours_count += 1
                else:
                    self._off_hours_count = 0
                continue

            snapshot = self.data_capture.snapshot(self.ws_engine.state_cache)
            index_data = snapshot["index"]
            futures_data = snapshot["futures"]
            options_data = snapshot["options"]
            stocks_data = snapshot["stocks"]

            target_size = sum(len(keys) for keys in getattr(self.ws_engine, '_subscriptions', {}).values())
            cache_size = len(self.ws_engine.state_cache)
            if self.ws_engine.is_connected and target_size > 0:
                if cache_size < target_size - 5:
                    logger.warning(f"Data integrity warning: Cache has {cache_size}/{target_size} instruments. Waiting for stream...")
                    self._stale_tick_count += 1
                    if self._stale_tick_count > 2:
                        logger.error("Data stream incomplete. Forcing WS reconnect...")
                        self.ws_engine.is_connected = False
                        self._stale_tick_count = 0
                    continue

            index_ltp = index_data.get("ltp", 0)
            if index_ltp == 0:
                continue

            if index_ltp == self._last_index_ltp:
                self._stale_tick_count += 1
                if self._stale_tick_count >= self._STALE_THRESHOLD:
                    logger.warning(
                        f"⚠️ INDEX LTP FROZEN at {index_ltp} for {self._stale_tick_count} consecutive ticks "
                        f"(~{self._stale_tick_count * self.EVAL_INTERVAL:.0f}s) — reconnecting WebSocket NOW"
                    )
                    self.ws_engine.is_connected = False
                    self._stale_tick_count = 0
                    self._last_index_ltp = None
                    self._boot_diag_done = False
                    continue
            else:
                if self._stale_tick_count > 0:
                    logger.info(f"✓ LTP unfrozen after {self._stale_tick_count} ticks (was {self._last_index_ltp} → now {index_ltp})")
                self._stale_tick_count = 0
                self._last_index_ltp = index_ltp

            if not self._boot_diag_done:
                self.data_capture.run_boot_diagnostic(self.ws_engine.state_cache)
                self._boot_diag_done = True

            try:
                gv1 = self.g1.analyze(index_data)
                gv2 = self.g2.analyze(futures_data, index_ltp, options_data, self.resolver.atm_strike)
                gv3 = self.g3.analyze(options_data, self.resolver.atm_strike)
                gv4 = self.g4.analyze(stocks_data, index_data.get("velocity_60s", 0))
                gv5 = self.g5.analyze(futures_data, index_data, stocks_data,
                                       index_ltp, gv1, gv2, gv3, gv4)
                gv6 = self.g6.analyze(stocks_data)

                net = (gv1.combined_score + gv2.combined_score + gv3.combined_score +
                       gv4.combined_score + gv5.combined_score + gv6.combined_score)

                logger.info(f"IDX:{index_ltp:.1f} | G1:{gv1.combined_score:+d} G2:{gv2.combined_score:+d} "
                             f"G3:{gv3.combined_score:+d} G4:{gv4.combined_score:+d} G5:{gv5.combined_score:+d} "
                             f"G6:{gv6.combined_score:+d} | Net:{net:+d}")

                group_dirs = [gv1.direction, gv2.direction, gv3.direction,
                              gv4.direction, gv5.direction, gv6.direction]

                if self.paper_trader.has_active_buy:
                    await self.paper_trader.check_buy_reversal(net, group_dirs)
                if self.real_trader and self.real_trader.has_active_buy:
                    await self.real_trader.check_buy_reversal(net, group_dirs)

                if self.paper_trader.has_active_sell:
                    await self.paper_trader.check_sell_reversal(net, group_dirs)
                if self.real_trader and self.real_trader.has_active_sell:
                    await self.real_trader.check_sell_reversal(net, group_dirs)

                # Evaluate new trade if either side is empty (allowing independent CE/PE legs)
                if (not self.paper_trader.has_active_buy or not self.paper_trader.has_active_sell):
                    verdict = self.decision_engine.evaluate(
                        gv1, gv2, gv3, gv4, gv5, gv6,
                        self.paper_trader.has_active_buy,
                        self.paper_trader.has_active_sell,
                    )

                    if verdict.action != "NO_TRADE":
                        trading_exp = self.resolver.get_trading_expiry()
                        tasks = [
                            self.paper_trader.enter_trade(verdict, index_ltp, self.ws_engine.state_cache, trading_exp)
                        ]
                        if self.real_trader is not None:
                            tasks.append(
                                self.real_trader.enter_trade(verdict, index_ltp, self.ws_engine.state_cache, trading_exp)
                            )
                        results = await asyncio.gather(*tasks)
                        if results[0]: # Paper entry success confirms it
                            self.decision_engine.confirm_entry()
            except Exception as e:
                logger.error(f"Error during swarm evaluation: {e}")

            if self.data_capture.tick_count % 20 == 0:
                await self.mem.log_swarm_snapshot(
                    gv1.combined_score, gv2.combined_score, gv3.combined_score,
                    gv4.combined_score, gv5.combined_score, net,
                    f"BUY:{self.paper_trader.has_active_buy} SELL:{self.paper_trader.has_active_sell}",
                    f"G5_arb={getattr(gv5, 'arb_detail', '')}"
                )

    async def run_forever(self):
        if not await self.boot_sequence():
            logger.error("Boot failed. Exiting.")
            return

        tasks = [
            self.ws_engine.listen(),
            self.evaluation_loop(),
            self._housekeeping(),
            self.real_trader.monitor_loop(),
            self.real_trader._ws_keepalive_loop(),
            self.real_trader._position_sync_loop(),
        ]
        if self.theta_engine:
            tasks.append(self.theta_engine.run())

        await asyncio.gather(*tasks)

    async def _housekeeping(self):
        while True:
            await asyncio.sleep(600)
            await self.mem.cleanup_old_snapshots()

async def main():
    bot = SwarmController()
    try:
        await bot.run_forever()
    finally:
        if bot.ws_engine:
            await bot.ws_engine.close()
        if bot.paper_trader:
            await bot.paper_trader.cleanup()
        if bot.real_trader and bot.real_trader.api:
            try:
                bot.real_trader.api.close_websocket()
            except:
                pass

if __name__ == "__main__":
    start_health_server(7860)
    if platform.system() == "Windows":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )
    logging.getLogger("websockets").setLevel(logging.WARNING)

    try:
        logger.info("Starting Nifty 50 Swarm Arbitrage Bot...")
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Bot stopped manually.")
    except Exception as e:
        logger.critical(f"FATAL CRASH: {e}", exc_info=True)
