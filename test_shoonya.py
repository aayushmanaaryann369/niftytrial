import os
import sys
import time
import csv
import yaml
import logging
from datetime import datetime, timezone, timedelta
import asyncio
import requests
from dotenv import load_dotenv

# Set timezone
IST = timezone(timedelta(hours=5, minutes=30))

# Configure logging to console
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s.%(msecs)03d | %(levelname)s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("TEST.Shoonya")

# Monkey-patch requests.post to capture and print raw requests and responses
_original_post = requests.post
def patched_post(url, *args, **kwargs):
    logger.info(f"[REST REQ] URL={url} | Args={args} | Kwargs={kwargs}")
    resp = _original_post(url, *args, **kwargs)
    logger.info(f"[REST RESP] URL={url} | Status={resp.status_code} | Text={resp.text}")
    return resp
requests.post = patched_post

# Force proxy env variables prior to importing api_helper/NorenApiPy to guarantee routing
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

# Import API wrapper
from api_helper import NorenApiPy

# Cache to store ticks
tick_cache = {}
ws_ticks_received = 0

def on_ws_tick(msg):
    global ws_ticks_received
    ws_ticks_received += 1
    t = datetime.now(IST)
    token = msg.get('key') or msg.get('tk')
    ltp = msg.get('lp') or msg.get('v')
    logger.info(f"[WS TICK] {t.strftime('%H:%M:%S.%f')[:-3]} | Token={token} | LTP={ltp} | Raw={msg}")
    if token and ltp:
        tick_cache[token] = {
            'ltp': float(ltp),
            'ts': time.monotonic()
        }

def on_order_update(msg):
    t = datetime.now(IST)
    logger.info(f"[WS ORDER UPDATE] {t.strftime('%H:%M:%S.%f')[:-3]} | Raw={msg}")

def on_ws_open():
    logger.info("Shoonya WebSocket connected!")

def get_nearest_expiry():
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
    return valid_expiries[0].strftime('%d-%b-%Y').upper() if valid_expiries else None

def load_options_symbols(expiry_str, atm_strike):
    symbol_cache = {}
    strikes = [atm_strike + i * 50 for i in range(-10, 11)]
    logger.info(f"Loading strikes ATM±10: {strikes}")
    
    with open("NFO_symbols.txt", 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get('Symbol') == 'NIFTY' and row.get('Instrument') == 'OPTIDX':
                if row.get('Expiry') == expiry_str:
                    try:
                        strike = int(round(float(row['StrikePrice'])))
                        if strike in strikes:
                            opt_type = row.get('OptionType', '')
                            key = (strike, opt_type)
                            symbol_cache[key] = {
                                'tsym': row['TradingSymbol'],
                                'token': row['Token'],
                                'lot_size': int(row['LotSize']),
                                'key': f"NFO|{row['Token']}"
                            }
                    except ValueError:
                        continue
    return symbol_cache

async def main():
    logger.info("=== STARTING SHOONYA ORDER AND WEBSOCKET TRACKING TEST ===")
    
    # 1. Login to Shoonya API
    api = NorenApiPy()
    logger.info("Validating/Refreshing Shoonya session...")
    try:
        api.check_and_refresh_token()
    except Exception as e:
        logger.critical(f"Shoonya authentication failed: {e}")
        return

    # 2. Get Nifty 50 Index LTP via REST
    logger.info("Fetching Nifty 50 Index LTP via REST...")
    index_ltp = 0.0
    try:
        res = api.get_quotes(exchange='NSE', token='26000')
        if res and isinstance(res, dict) and res.get('stat') == 'Ok':
            index_ltp = float(res.get('lp', 0.0))
            logger.info(f"Nifty 50 Index LTP fetched: {index_ltp}")
        else:
            logger.warning(f"Failed to fetch quotes for Nifty 50: {res}")
    except Exception as e:
        logger.error(f"Error fetching Nifty 50 quotes: {e}")
    
    if index_ltp == 0.0:
        index_ltp = 24300.0  # Fallback
        logger.warning(f"Using default fallback index LTP: {index_ltp}")

    # 3. Calculate ATM and nearest expiry
    atm_strike = int(round(index_ltp / 50.0) * 50)
    nearest_expiry = get_nearest_expiry()
    logger.info(f"ATM Strike: {atm_strike} | Nearest Expiry: {nearest_expiry}")
    
    if not nearest_expiry:
        logger.error("Could not find any future options expiry in NFO_symbols.txt")
        return

    # 4. Load ATM+-10 options symbol details
    symbol_cache = load_options_symbols(nearest_expiry, atm_strike)
    logger.info(f"Total resolved option contracts: {len(symbol_cache)}")

    # 5. Extract tokens and map tokens back to options
    tokens_to_sub = []
    token_to_opt = {}
    for key, val in symbol_cache.items():
        tokens_to_sub.append(val['key'])
        token_to_opt[val['token']] = key # Maps string token (e.g. "44668") -> (strike, opt_type)

    logger.info(f"Subscribing to {len(tokens_to_sub)} tokens on Shoonya WebSocket...")

    # 6. Start WebSocket connection
    api.start_websocket(
        subscribe_callback=on_ws_tick,
        order_update_callback=on_order_update,
        socket_open_callback=on_ws_open
    )

    # Allow connection handshake
    await asyncio.sleep(2.0)
    
    # Subscribe to option instruments
    api.subscribe(tokens_to_sub)
    logger.info("Subscribed successfully! Listening for ticks for 30 seconds...")
    
    # 7. Listen to WebSocket ticks for 30 seconds
    await asyncio.sleep(30.0)

    # 8. Check if ticks received, if not fallback to REST
    logger.info(f"Ticks received over websocket: {ws_ticks_received}")
    
    ce_opt = symbol_cache.get((atm_strike, 'CE'))
    pe_opt = symbol_cache.get((atm_strike, 'PE'))

    if not ce_opt or not pe_opt:
        logger.error("Could not find ATM CE or PE details in symbol master.")
        return

    ce_ltp = 0.0
    pe_ltp = 0.0

    # Try resolving from WebSocket tick cache
    ce_ws_data = tick_cache.get(ce_opt['token']) or tick_cache.get(ce_opt['key'])
    pe_ws_data = tick_cache.get(pe_opt['token']) or tick_cache.get(pe_opt['key'])

    if ce_ws_data:
        ce_ltp = ce_ws_data['ltp']
        logger.info(f"Resolved CE LTP from WebSocket tick cache: {ce_ltp}")
    if pe_ws_data:
        pe_ltp = pe_ws_data['ltp']
        logger.info(f"Resolved PE LTP from WebSocket tick cache: {pe_ltp}")

    # Fallback to REST if WS tick cache is empty
    if ce_ltp == 0.0:
        logger.info(f"WS tick cache dry for ATM CE. Querying REST quotes for {ce_opt['tsym']}...")
        try:
            res = api.get_quotes(exchange='NFO', token=ce_opt['token'])
            if res and isinstance(res, dict) and res.get('stat') == 'Ok':
                ce_ltp = float(res.get('lp', 0.0))
                logger.info(f"REST fetched CE LTP: {ce_ltp}")
        except Exception as e:
            logger.error(f"Failed to fetch REST quote for ATM CE: {e}")

    if pe_ltp == 0.0:
        logger.info(f"WS tick cache dry for ATM PE. Querying REST quotes for {pe_opt['tsym']}...")
        try:
            res = api.get_quotes(exchange='NFO', token=pe_opt['token'])
            if res and isinstance(res, dict) and res.get('stat') == 'Ok':
                pe_ltp = float(res.get('lp', 0.0))
                logger.info(f"REST fetched PE LTP: {pe_ltp}")
        except Exception as e:
            logger.error(f"Failed to fetch REST quote for ATM PE: {e}")

    # Final hard fallback if both REST and WS failed (to avoid crash and verify placement anyway)
    if ce_ltp == 0.0:
        ce_ltp = 150.0
        logger.warning(f"Using default hard fallback CE LTP: {ce_ltp}")
    if pe_ltp == 0.0:
        pe_ltp = 150.0
        logger.warning(f"Using default hard fallback PE LTP: {pe_ltp}")

    # 9. Subscribe to order updates explicitly
    api.subscribe_orders()
    logger.info("Subscribed to order updates.")

    # 10. Place LMT Orders for CE and PE options at current LTP
    logger.info("=== PLACING ATM CE ORDER ===")
    ce_ord_id = None
    try:
        ret = api.place_order(
            buy_or_sell="B",
            product_type="I",
            exchange="NFO",
            tradingsymbol=ce_opt['tsym'],
            quantity=ce_opt['lot_size'],
            discloseqty=0,
            price_type="LMT",
            price=ce_ltp,
            trigger_price=0,
            retention="DAY",
            remarks="test_shoonya_ce"
        )
        logger.info(f"ATM CE Order placement response: {ret}")
        if isinstance(ret, dict) and ret.get('stat') == 'Ok':
            ce_ord_id = ret.get('norenordno')
        elif isinstance(ret, str):
            ce_ord_id = ret
    except Exception as e:
        logger.error(f"Exception placing CE order: {e}")

    logger.info("=== PLACING ATM PE ORDER ===")
    pe_ord_id = None
    try:
        ret = api.place_order(
            buy_or_sell="B",
            product_type="I",
            exchange="NFO",
            tradingsymbol=pe_opt['tsym'],
            quantity=pe_opt['lot_size'],
            discloseqty=0,
            price_type="LMT",
            price=pe_ltp,
            trigger_price=0,
            retention="DAY",
            remarks="test_shoonya_pe"
        )
        logger.info(f"ATM PE Order placement response: {ret}")
        if isinstance(ret, dict) and ret.get('stat') == 'Ok':
            pe_ord_id = ret.get('norenordno')
        elif isinstance(ret, str):
            pe_ord_id = ret
    except Exception as e:
        logger.error(f"Exception placing PE order: {e}")

    # 11. Track orders for 30 seconds
    logger.info("=== TRACKING PLACED ORDERS FOR 30 SECONDS ===")
    logger.info(f"CE Order ID: {ce_ord_id}")
    logger.info(f"PE Order ID: {pe_ord_id}")

    start_track = time.monotonic()
    while time.monotonic() - start_track < 30.0:
        await asyncio.sleep(2.0)
        
        # Track CE status
        if ce_ord_id:
            try:
                hist = api.single_order_history(orderno=ce_ord_id)
                if hist:
                    records = hist if isinstance(hist, list) else [hist]
                    latest = records[-1]
                    logger.info(f"[CE ORDER STATUS] ID={ce_ord_id} | Status={latest.get('status')} | Reason={latest.get('rejreason') or 'N/A'}")
            except Exception as e:
                logger.error(f"Error querying CE order history: {e}")

        # Track PE status
        if pe_ord_id:
            try:
                hist = api.single_order_history(orderno=pe_ord_id)
                if hist:
                    records = hist if isinstance(hist, list) else [hist]
                    latest = records[-1]
                    logger.info(f"[PE ORDER STATUS] ID={pe_ord_id} | Status={latest.get('status')} | Reason={latest.get('rejreason') or 'N/A'}")
            except Exception as e:
                logger.error(f"Error querying PE order history: {e}")

    # Cleanup and close websocket
    logger.info("=== CLOSING WEBSOCKET AND FINISHING TEST ===")
    try:
        api.close_websocket()
        logger.info("WebSocket closed successfully.")
    except Exception as e:
        logger.error(f"Error closing WebSocket: {e}")

if __name__ == "__main__":
    asyncio.run(main())
