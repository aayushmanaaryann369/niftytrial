import os
import sys
import time
import csv
import yaml
import logging
import asyncio
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

# Set timezone
IST = timezone(timedelta(hours=5, minutes=30))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s.%(msecs)03d | %(levelname)s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("TEST.TslExits")

# Force proxy env variables prior to importing bot modules to guarantee routing
load_dotenv()
my_socks_ip = os.getenv("MY_STATIC_PROXY_IP")
my_socks_user = os.getenv("PROXY_USER")
my_socks_pass = os.getenv("PROXY_PASS")

if my_socks_ip:
    if ":" not in my_socks_ip:
        my_socks_ip = f"{my_socks_ip}:1080"
    if my_socks_user and my_socks_pass:
        proxy_url = f"socks5h://{my_socks_user}:{my_socks_pass}@{my_socks_ip}"
    else:
        proxy_url = f"socks5h://{my_socks_ip}"
    os.environ["HTTP_PROXY"] = proxy_url
    os.environ["HTTPS_PROXY"] = proxy_url
    logger.info(f"Forced SOCKS5 proxy environment: {proxy_url}")
else:
    proxy_url = os.getenv("HTTP_PROXY")
    if proxy_url:
        os.environ["HTTP_PROXY"] = proxy_url
        os.environ["HTTPS_PROXY"] = proxy_url
        logger.info(f"Forced HTTP proxy environment: {proxy_url}")

# Enable Real Trading in bot configuration
import bot_config
bot_config.REAL_TRADING_ENABLED = True
bot_config.OPTION_SELLING_ENABLED = True

# Import production code components
from memory_manager import SwarmMemoryManager
from instrument_resolver import InstrumentResolver
from paper_trader import PaperTrader, ActiveTrade
from realtrade import RealTrader

class MockVerdict:
    def __init__(self, action: str, strike: int, option_type: str, direction: str):
        self.action = action        # "BUY", "SELL", or "NO_TRADE"
        self.trade_type = action    # "BUY" or "SELL"
        self.strike = strike
        self.option_type = option_type
        self.direction = direction
        self.score = 32
        self.group_scores = {"G1": 10, "G2": 10, "G3": 12}
        self.arb_context = "Swarm Arbitrage Test Run"
        self.limit_price = 0.0
        self.reasoning = "Test reasoning for swarm bot"

async def main():
    logger.info("=== STARTING SWARM REALTRADER TSL PIPELINE INTEGRATION TEST ===")

    # 1. Initialize PostgreSQL Memory Manager
    logger.info("Initializing SwarmMemoryManager...")
    mem = SwarmMemoryManager()
    if not await mem.initialize():
        logger.error("Failed to connect to PostgreSQL. Test cannot proceed.")
        return
    logger.info("✓ SwarmMemoryManager initialized.")

    # 2. Initialize Instrument Resolver
    logger.info("Initializing InstrumentResolver...")
    resolver = InstrumentResolver()
    if not await resolver.initialize():
        logger.error("Failed to initialize InstrumentResolver.")
        return
    logger.info("✓ InstrumentResolver initialized.")

    # 3. Load Upstox access token and fetch reference Index LTP
    access_token = os.getenv("UPSTOX_ACCESS_TOKEN")
    logger.info("Fetching reference Nifty 50 Index LTP...")
    index_ltp = await resolver.fetch_index_rest(access_token)
    if index_ltp == 0:
        index_ltp = resolver.index_last_price or 24300.0
    logger.info(f"Nifty 50 Index Reference Price: {index_ltp}")

    # 4. Resolve ATM options details
    atm_strike = int(round(index_ltp / 50.0) * 50)
    exp = resolver.options_expiry
    if not exp:
        logger.error("Could not resolve options expiry date.")
        return
    expiry_str = exp.strftime('%d-%b-%Y').upper()
    logger.info(f"ATM Strike: {atm_strike} | Expiry: {expiry_str}")

    # Ensure all required strikes are in subscribed_strikes to prevent dynamic ws check bypass
    for offset in [-300, -250, -200, -150, -100, -50, 0, 50, 100, 150, 200, 250, 300]:
        resolver.subscribed_strikes.add(atm_strike + offset)

    # Pre-populate state cache with mock LTPs so paper entry succeeds immediately
    ce_key_upstox = resolver.get_option_key(atm_strike, "CE")
    pe_key_upstox = resolver.get_option_key(atm_strike - 100, "PE")  # Out of the money put option strike for writing
    
    state_cache = {}
    if ce_key_upstox:
        state_cache[ce_key_upstox] = {"ltp": 100.0}
    if pe_key_upstox:
        state_cache[pe_key_upstox] = {"ltp": 100.0}

    # 5. Initialize PaperTrader
    logger.info("Initializing PaperTrader...")
    paper_trader = PaperTrader(
        access_token, resolver, resolver.lot_size,
        state_cache=state_cache, ws_engine=None
    )
    logger.info("✓ PaperTrader initialized.")

    # 6. Initialize RealTrader
    logger.info("Initializing RealTrader...")
    real_trader = RealTrader(paper_trader, resolver)
    
    logger.info("Logging in to Shoonya API...")
    login_ok = await asyncio.get_event_loop().run_in_executor(None, real_trader.login)
    if not login_ok:
        logger.critical("Shoonya authentication failed.")
        return
    logger.info("✓ Shoonya Login successful.")

    # Inject getters into paper_trader (exactly like main_swarm.py)
    paper_trader.shoonya_ltp_getter = real_trader._get_shoonya_ltp
    paper_trader.shoonya_rest_ltp_getter = real_trader._get_shoonya_rest_ltp
    paper_trader.shoonya_sub_func = real_trader.subscribe_dynamic
    logger.info("✓ Price getters and dynamic subscription functions injected.")

    # 7. Start WebSocket and register callbacks
    shoonya_tokens = ["NSE|26000"]
    ce_key = (atm_strike, 'CE', expiry_str)
    pe_otm_key_shoonya = (atm_strike - 100, 'PE', expiry_str)
    
    ce_tok = ""
    pe_otm_tok = ""
    if ce_key in real_trader._symbol_cache:
        ce_tok = real_trader._symbol_cache[ce_key]['token']
        shoonya_tokens.append(f"NFO|{ce_tok}")
    if pe_otm_key_shoonya in real_trader._symbol_cache:
        pe_otm_tok = real_trader._symbol_cache[pe_otm_key_shoonya]['token']
        shoonya_tokens.append(f"NFO|{pe_otm_tok}")

    real_trader._subscribed_tokens = list(shoonya_tokens)

    def on_shoonya_tick(msg):
        try:
            real_trader.on_tick(msg)
        except Exception as e:
            logger.error("Error in on_tick: %s", e)

    def on_shoonya_open():
        logger.info("Shoonya WebSocket connected in test! Subscribing to tokens...")
        try:
            real_trader.api.subscribe_orders()
        except Exception as e:
            logger.error(f"Failed to subscribe to order updates: {e}")
        for token in real_trader._subscribed_tokens:
            try:
                real_trader.api.subscribe(token, feed_type='t')
            except Exception as e:
                logger.error(f"Failed to subscribe to {token} on open: {e}")

    logger.info("Starting Shoonya WebSocket...")
    real_trader.api.start_websocket(
        subscribe_callback=on_shoonya_tick,
        order_update_callback=real_trader.on_order_update,
        socket_open_callback=on_shoonya_open,
        socket_close_callback=real_trader._on_ws_close,
        socket_error_callback=real_trader._on_ws_error
    )
    real_trader._ws_running = True

    logger.info("Waiting 5 seconds for initial quotes subscription...")
    await asyncio.sleep(5.0)

    # 8. Start RealTrader's background tasks
    logger.info("Starting RealTrader background loops...")
    monitor_task = asyncio.create_task(real_trader.monitor_loop())
    keepalive_task = asyncio.create_task(real_trader._ws_keepalive_loop())

    # ==========================================
    # TEST SCENARIO A: BUY TSL TRIGGER
    # ==========================================
    logger.info("\n" + "="*50 + "\nTEST SCENARIO A: BUY TSL TRIGGER PIPELINE\n" + "="*50)
    
    # 1. Enter BUY CE
    verdict_buy = MockVerdict("BUY", atm_strike, "CE", "BULL")
    logger.info("Triggering BUY verdict entry...")
    if ce_tok:
        real_trader.shoonya_tick_cache[f"NFO|{ce_tok}"] = {"ltp": 100.0, "ts": time.monotonic()}
    
    entered = await real_trader.enter_trade(verdict_buy, index_ltp, state_cache)
    logger.info(f"RealTrader BUY entry status: {entered}")
    
    # Wait for order placement
    await asyncio.sleep(4.0)

    # Simulate price gain: LTP goes to 125.0 (25% gain)
    logger.info("Simulating price rise to 125.0 (should activate TSL and set SL to 125 * 0.88 = 110.00)...")
    if ce_tok:
        real_trader.shoonya_tick_cache[f"NFO|{ce_tok}"] = {"ltp": 125.0, "ts": time.monotonic()}
    if real_trader.buy_trade:
        real_trader.buy_trade.peak = 125.0
        
    await asyncio.sleep(4.0)
    if real_trader.buy_trade:
        logger.info(f"Current BUY trade state: peak={real_trader.buy_trade.peak}, trailing_sl={real_trader.buy_trade.trailing_sl}")

    # Simulate price drop to 109.0 (TSL hit)
    logger.info("Simulating price drop to 109.0 (below TSL=110.00). Expecting exit...")
    if ce_tok:
        real_trader.shoonya_tick_cache[f"NFO|{ce_tok}"] = {"ltp": 109.0, "ts": time.monotonic()}
    
    await asyncio.sleep(6.0)
    logger.info(f"Is BUY active: {real_trader.has_active_buy}")

    # ==========================================
    # TEST SCENARIO B: SELL TSL TRIGGER (POST-LOCK)
    # ==========================================
    logger.info("\n" + "="*50 + "\nTEST SCENARIO B: SELL TSL TRIGGER PIPELINE\n" + "="*50)

    # 1. Enter SELL PE
    verdict_sell = MockVerdict("SELL", atm_strike, "PE", "BEAR")
    logger.info("Triggering SELL verdict entry...")
    if pe_otm_tok:
        real_trader.shoonya_tick_cache[f"NFO|{pe_otm_tok}"] = {"ltp": 100.0, "ts": time.monotonic()}

    entered = await real_trader.enter_trade(verdict_sell, index_ltp, state_cache)
    logger.info(f"RealTrader SELL entry status: {entered}")

    await asyncio.sleep(4.0)

    # Fast-forward time to bypass the 1-hour minimum hold time (lock)
    if real_trader.sell_trade:
        logger.info("Fast-forwarding SELL trade entry time by 1.1 hours to bypass lock...")
        real_trader.sell_trade.entry_time = datetime.now(IST) - timedelta(hours=1.1)

    # Simulate price drop: LTP goes to 65.0 (35% gain for seller)
    logger.info("Simulating premium drop to 65.0 (profit >= 30%, Phase 4 TSL sets to 65 * 1.08 = 70.20)...")
    if pe_otm_tok:
        real_trader.shoonya_tick_cache[f"NFO|{pe_otm_tok}"] = {"ltp": 65.0, "ts": time.monotonic()}
    if real_trader.sell_trade:
        real_trader.sell_trade.trough = 65.0

    await asyncio.sleep(4.0)
    if real_trader.sell_trade:
        logger.info(f"Current SELL trade state: trough={real_trader.sell_trade.trough}, trailing_sl={real_trader.sell_trade.trailing_sl}")

    # Simulate price rise to 71.0 (TSL hit)
    logger.info("Simulating premium rise to 71.0 (above TSL=70.20). Expecting exit...")
    if pe_otm_tok:
        real_trader.shoonya_tick_cache[f"NFO|{pe_otm_tok}"] = {"ltp": 71.0, "ts": time.monotonic()}

    await asyncio.sleep(6.0)
    logger.info(f"Is SELL active: {real_trader.has_active_sell}")

    # Clean up tasks
    logger.info("=== CLEANING UP RESOURCES ===")
    monitor_task.cancel()
    keepalive_task.cancel()
    
    try:
        real_trader.api.close_websocket()
        logger.info("WebSocket closed successfully.")
    except Exception as e:
        logger.error("Error closing WebSocket: %s", e)

    await paper_trader.cleanup()
    logger.info("=== TEST RUN COMPLETED SUCCESSFULLY ===")

if __name__ == "__main__":
    asyncio.run(main())
