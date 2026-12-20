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

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s.%(msecs)03d | %(levelname)s | %(name)s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("TEST.Basket")

load_dotenv()

from api_helper import NorenApiPy, Order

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

def load_options_symbols(expiry_str, strikes):
    symbol_cache = {}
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
    logger.info("=== STARTING BASKET ORDER TEST ===")
    
    # 1. Login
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

    atm_strike = int(round(index_ltp / 50.0) * 50)
    nearest_expiry = get_nearest_expiry()
    logger.info(f"ATM Strike: {atm_strike} | Nearest Expiry: {nearest_expiry}")

    # For Theta Engine ATM±5:
    ce_strike = atm_strike + 250
    pe_strike = atm_strike - 250
    logger.info(f"Target strikes: CE={ce_strike}, PE={pe_strike}")

    symbol_cache = load_options_symbols(nearest_expiry, [ce_strike, pe_strike])
    logger.info(f"Symbol cache loaded: {symbol_cache}")

    ce_opt = symbol_cache.get((ce_strike, 'CE'))
    pe_opt = symbol_cache.get((pe_strike, 'PE'))

    if not ce_opt or not pe_opt:
        logger.error("Could not find CE or PE strikes in symbol master.")
        return

    # Define limit price very HIGH (e.g. ₹999.00) so they don't execute
    orders = [
        Order(
            buy_or_sell='S',
            product_type='I',
            exchange='NFO',
            tradingsymbol=ce_opt['tsym'],
            price_type='LMT',
            quantity=ce_opt['lot_size'],
            price=999.0,
            trigger_price=0.0,
            remarks='TEST_BASKET_CE'
        ),
        Order(
            buy_or_sell='S',
            product_type='I',
            exchange='NFO',
            tradingsymbol=pe_opt['tsym'],
            price_type='LMT',
            quantity=pe_opt['lot_size'],
            price=999.0,
            trigger_price=0.0,
            remarks='TEST_BASKET_PE'
        )
    ]

    logger.info("Placing basket of orders...")
    
    import concurrent.futures
    
    def execute_basket(api_instance, order_list):
        results = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
            future_to_order = {
                executor.submit(api_instance.placeOrder, o): o 
                for o in order_list
            }
            for future in concurrent.futures.as_completed(future_to_order):
                o = future_to_order[future]
                try:
                    res = future.result()
                    results.append((o, res))
                    logger.info(f"Placed {o.tradingsymbol} | Response: {res}")
                except Exception as exc:
                    logger.error(f"Failed {o.tradingsymbol} | Error: {exc}")
                    results.append((o, None))
        return results

    # Execute
    results = execute_basket(api, orders)

    # Allow some time for order book registration
    await asyncio.sleep(2.0)

    # Cancel placed orders immediately
    for order, res in results:
        if res and isinstance(res, dict) and res.get('stat') == 'Ok':
            order_id = res.get('norenordno')
            if order_id:
                logger.info(f"Cancelling order {order_id} for {order.tradingsymbol}...")
                try:
                    cancel_res = api.cancel_order(orderno=order_id)
                    logger.info(f"Cancel Response: {cancel_res}")
                except Exception as e:
                    logger.error(f"Cancel failed for {order_id}: {e}")

if __name__ == "__main__":
    asyncio.run(main())
