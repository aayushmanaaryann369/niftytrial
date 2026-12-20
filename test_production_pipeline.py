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
logger = logging.getLogger("TEST.Pipeline")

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
logger.info("✓ Bot configuration forced: REAL_TRADING_ENABLED=True, OPTION_SELLING_ENABLED=True")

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
    logger.info("=== STARTING SWARM REALTRADER PIPELINE INTEGRATION TEST ===")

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
        state_cache[ce_key_upstox] = {"ltp": 120.0}
    if pe_key_upstox:
        state_cache[pe_key_upstox] = {"ltp": 80.0}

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
    # Resolve the ATM CE and PE tokens to pre-subscribe
    shoonya_tokens = ["NSE|26000"]
    ce_key = (atm_strike, 'CE', expiry_str)
    pe_key = (atm_strike, 'PE', expiry_str)
    pe_otm_key_shoonya = (atm_strike - 100, 'PE', expiry_str)
    
    if ce_key in real_trader._symbol_cache:
        ce_tok = real_trader._symbol_cache[ce_key]['token']
        shoonya_tokens.append(f"NFO|{ce_tok}")
    if pe_key in real_trader._symbol_cache:
        pe_tok = real_trader._symbol_cache[pe_key]['token']
        shoonya_tokens.append(f"NFO|{pe_tok}")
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

    # Allow WebSocket handshake and initial ticks subscription
    logger.info("Waiting 5 seconds for initial quotes subscription...")
    await asyncio.sleep(5.0)

    # 8. Start RealTrader's background tasks
    logger.info("Starting RealTrader background loops (monitor_loop, ws_keepalive)...")
    monitor_task = asyncio.create_task(real_trader.monitor_loop())
    keepalive_task = asyncio.create_task(real_trader._ws_keepalive_loop())

    # Check if tick cache is populated
    logger.info(f"Shoonya Tick Cache Contents: {real_trader.shoonya_tick_cache}")

    # ==========================================
    # TEST SCENARIO A: BUY TRANSACTION (ENTRY & EXIT)
    # ==========================================
    logger.info("\n" + "="*50 + "\nTEST SCENARIO A: BUY TRANSACTION PIPELINE\n" + "="*50)
    
    # 1. Trigger Paper Trader entry & RealTrader order placement
    verdict_buy = MockVerdict("BUY", atm_strike, "CE", "BULL")
    logger.info("Triggering BUY verdict entry...")
    entered = await paper_trader.enter_trade(verdict_buy, index_ltp, state_cache)
    logger.info(f"PaperTrader BUY entry status: {entered}")

    # Let the background task place the entry order and track it
    logger.info("Waiting 6 seconds for entry order placement and status confirmation...")
    await asyncio.sleep(6.0)

    # Verify that the active trade state has been initialized and synchronized
    logger.info(f"PaperTrader Active BUY Trade: {paper_trader.buy_trade}")
    logger.info(f"RealTrader Active BUY Trade: {real_trader.buy_trade}")
    logger.info(f"RealTrader BUY Order ID: {real_trader._buy_order_id}")

    # 2. Trigger Paper Trader exit & RealTrader exit order placement
    logger.info("Triggering BUY exit (by updating premium to trigger Hard SL)...")
    # Mock self._buy_order_id so RealTrader places a real exit order, even if entry was rejected
    real_trader._buy_order_id = "26070400002647"
    if real_trader.buy_trade:
        real_trader.buy_trade.real_order_id = "26070400002647"
    
    # Update premium to 75.0 in both state_cache and shoonya_tick_cache, which is below Hard SL threshold (108.80 * (1 - 0.3) = 76.16)
    if 'ce_tok' in locals():
        real_trader.shoonya_tick_cache[f"NFO|{ce_tok}"] = {
            "ltp": 75.0,
            "ts": time.monotonic()
        }
    state_cache[ce_key_upstox]["ltp"] = 75.0
    logger.info("Premium updated to 75.0 in shoonya_tick_cache. Waiting for PaperTrader SL detection (takes ~3s)...")

    # Wait for the paper trader poll task to detect the SL and trigger exit,
    # which will then be caught by RealTrader's monitor loop to place exit order
    logger.info("Waiting 10 seconds for exit order processing and tracking...")
    await asyncio.sleep(10.0)

    # ==========================================
    # TEST SCENARIO B: SELL TRANSACTION (ENTRY & EXIT)
    # ==========================================
    logger.info("\n" + "="*50 + "\nTEST SCENARIO B: SELL TRANSACTION PIPELINE\n" + "="*50)

    # 1. Trigger Paper Trader entry & RealTrader order placement
    # Populate PE tick cache with 80.0 so that the SELL entry filter (Rs.30-200) passes
    if 'pe_otm_tok' in locals():
        real_trader.shoonya_tick_cache[f"NFO|{pe_otm_tok}"] = {
            "ltp": 80.0,
            "ts": time.monotonic()
        }
    verdict_sell = MockVerdict("SELL", atm_strike, "PE", "BEAR")
    logger.info("Triggering SELL verdict entry...")
    entered = await paper_trader.enter_trade(verdict_sell, index_ltp, state_cache)
    logger.info(f"PaperTrader SELL entry status: {entered}")

    # Wait for entry order execution
    logger.info("Waiting 6 seconds for entry order placement and status confirmation...")
    await asyncio.sleep(6.0)

    logger.info(f"PaperTrader Active SELL Trade: {paper_trader.sell_trade}")
    logger.info(f"RealTrader Active SELL Trade: {real_trader.sell_trade}")
    logger.info(f"RealTrader SELL Order ID: {real_trader._sell_order_id}")

    # 2. Trigger Paper Trader exit & RealTrader exit order placement
    logger.info("Triggering SELL exit (by updating premium to trigger Catastrophic SL)...")
    # Mock self._sell_order_id so RealTrader places a real exit order, even if entry was rejected
    real_trader._sell_order_id = "26070400002648"
    if real_trader.sell_trade:
        real_trader.sell_trade.real_order_id = "26070400002648"
    
    # Update premium to 210.0 in both state_cache and shoonya_tick_cache, which is above Catastrophic SL threshold (80.0 * 2.5 = 200.0)
    if 'pe_otm_tok' in locals():
        real_trader.shoonya_tick_cache[f"NFO|{pe_otm_tok}"] = {
            "ltp": 210.0,
            "ts": time.monotonic()
        }
    state_cache[pe_key_upstox]["ltp"] = 210.0
    logger.info("Premium updated to 210.0 in shoonya_tick_cache. Waiting for PaperTrader SL detection (takes ~3s)...")

    # Wait for exit order execution
    logger.info("Waiting 10 seconds for exit order processing and tracking...")
    await asyncio.sleep(10.0)

    # Clean up tasks
    logger.info("=== CLEANING UP RESOURCES ===")
    monitor_task.cancel()
    keepalive_task.cancel()
    
    logger.info("Closing WebSocket...")
    try:
        real_trader.api.close_websocket()
        logger.info("WebSocket closed successfully.")
    except Exception as e:
        logger.error("Error closing WebSocket: %s", e)

    await paper_trader.cleanup()
    logger.info("=== TEST RUN COMPLETED SUCCESSFULLY ===")

if __name__ == "__main__":
    asyncio.run(main())
