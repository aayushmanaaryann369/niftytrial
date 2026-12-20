"""
Instrument Resolver for Nifty 50 Swarm Arbitrage Bot
Resolves all 74 instrument keys at boot:
  - 50 Nifty 50 constituent stocks (NSE_EQ)
  - 1 Nifty 50 Index (NSE_INDEX)
  - 3 Nifty Futures nearest expiries (NSE_FO)
  - 10 Option strikes ATM±5 × CE+PE = 20 instruments (NSE_FO)
All resolved from Upstox master CSV. No synthetic data.
"""

import gzip
import io
import os
import logging
import aiohttp
from datetime import datetime, date, time, timedelta, timezone
from typing import Optional, List, Dict, Tuple

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.InstrumentResolver")

# Nifty 50 constituent stock symbols (May 2026)
NIFTY_50_SYMBOLS = [
    "ADANIENT", "ADANIPORTS", "APOLLOHOSP", "ASIANPAINT", "AXISBANK",
    "BAJAJ-AUTO", "BAJFINANCE", "BAJAJFINSV", "BEL", "BHARTIARTL",
    "CIPLA", "COALINDIA", "DRREDDY", "EICHERMOT", "ETERNAL",
    "GRASIM", "HCLTECH", "HDFCBANK", "HDFCLIFE", "HINDALCO",
    "HINDUNILVR", "ICICIBANK", "INFY", "INDIGO", "ITC",
    "JIOFIN", "JSWSTEEL", "KOTAKBANK", "LT", "M&M",
    "MARUTI", "MAXHEALTH", "NESTLEIND", "NTPC", "ONGC",
    "POWERGRID", "RELIANCE", "SBILIFE", "SHRIRAMFIN", "SUNPHARMA",
    "TCS", "TATACONSUM", "TATAMOTORS", "TATASTEEL", "TECHM",
    "TITAN", "TRENT", "ULTRACEMCO", "WIPRO", "SBIN",
]

# Sector mapping for Group 4 agents
SECTOR_MAP = {
    "BANKING": ["HDFCBANK", "ICICIBANK", "AXISBANK", "KOTAKBANK", "SBIN"],
    "IT": ["TCS", "INFY", "HCLTECH", "WIPRO", "TECHM"],
    "AUTO": ["MARUTI", "TATAMOTORS", "BAJAJ-AUTO", "EICHERMOT", "M&M"],
    "PHARMA": ["SUNPHARMA", "DRREDDY", "CIPLA", "APOLLOHOSP"],
    "FMCG": ["HINDUNILVR", "ITC", "NESTLEIND", "TATACONSUM"],
    "METALS": ["TATASTEEL", "HINDALCO", "JSWSTEEL"],
    "ENERGY": ["RELIANCE", "ONGC", "NTPC", "POWERGRID", "COALINDIA"],
    "FINANCE": ["BAJFINANCE", "BAJAJFINSV", "HDFCLIFE", "SBILIFE", "SHRIRAMFIN", "JIOFIN"],
    "INFRA": ["LT", "GRASIM", "ULTRACEMCO", "ADANIENT", "ADANIPORTS"],
    "OTHERS": ["ASIANPAINT", "TITAN", "TRENT", "BEL", "INDIGO", "ETERNAL", "MAXHEALTH"],
}

# Approximate Nifty 50 free-float market cap weights (top heavyweights)
# Used by Group 5 divergence agent for weighted basket comparison
WEIGHT_MAP = {
    "HDFCBANK": 0.13, "RELIANCE": 0.10, "ICICIBANK": 0.08, "INFY": 0.06,
    "TCS": 0.05, "BHARTIARTL": 0.04, "ITC": 0.04, "LT": 0.03,
    "SBIN": 0.03, "AXISBANK": 0.03, "KOTAKBANK": 0.03, "BAJFINANCE": 0.03,
    "HINDUNILVR": 0.02, "MARUTI": 0.02, "SUNPHARMA": 0.02, "TATAMOTORS": 0.02,
    "M&M": 0.02, "HCLTECH": 0.02, "NTPC": 0.02, "TITAN": 0.02,
}


class InstrumentResolver:
    MASTER_URL_CSV = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.csv.gz"

    def __init__(self):
        self.index_key = "NSE_INDEX|Nifty 50"
        self.stock_keys: Dict[str, str] = {}      # symbol -> NSE_EQ|token
        self.future_keys: List[Dict] = []          # [{key, expiry, trading_symbol}] sorted by expiry
        self.option_keys: Dict[int, Dict[str, str]] = {}  # strike -> {CE: key, PE: key}
        self.next_option_keys: Dict[int, Dict[str, str]] = {}  # strike -> {CE: key, PE: key} for next week
        self.options_expiry: Optional[date] = None
        self.current_options_expiry: Optional[date] = None
        self.next_options_expiry: Optional[date] = None
        self.lot_size: int = 65
        self.atm_strike: int = 0
        self.subscribed_strikes = set()            # Dynamically tracked set of subscribed strikes
        self.all_instruments: List[Dict] = []
        self.index_last_price: float = 0.0

    async def initialize(self, index_ltp: float = 0.0) -> bool:
        """Full resolution of all 74 instruments."""
        try:
            logger.info("Step 1/5: Downloading Upstox master instrument data...")
            instruments = await self._download_master()
            if not instruments:
                logger.error("Step 1 FAILED: Empty instruments list.")
                return False
            self.all_instruments = instruments

            logger.info("Step 2/5: Resolving 50 Nifty stocks...")
            self._resolve_stocks(instruments)
            logger.info(f"  → Resolved {len(self.stock_keys)}/50 stocks")

            logger.info("Step 3/5: Resolving 3 Nifty Futures...")
            self._resolve_futures(instruments)
            logger.info(f"  → Resolved {len(self.future_keys)} futures")

            logger.info("Step 4/5: Resolving Options expiry dates...")
            self.current_options_expiry, self.next_options_expiry = self._resolve_options_expiries(instruments)
            if not self.current_options_expiry:
                logger.error("Step 4 FAILED: No valid options expiry found.")
                return False
            self.options_expiry = self.current_options_expiry
            logger.info(f"  → Current options expiry: {self.current_options_expiry}")
            logger.info(f"  → Next options expiry: {self.next_options_expiry}")

            logger.info("Step 5/5: Building options strike maps...")
            self._build_options_map(instruments, self.current_options_expiry, self.option_keys)
            logger.info(f"  → {len(self.option_keys)} current strikes mapped")
            if self.next_options_expiry:
                self._build_options_map(instruments, self.next_options_expiry, self.next_option_keys)
                logger.info(f"  → {len(self.next_option_keys)} next strikes mapped")

            self._log_summary()
            return True
        except Exception as e:
            logger.error(f"Instrument resolution error: {e}", exc_info=True)
            return False

    def get_trading_expiry(self) -> date:
        """Returns next-week expiry on Mon/Tue, current expiry on Wed–Fri."""
        weekday = datetime.now(IST).weekday()  # 0=Mon, 1=Tue, ...
        if weekday in (0, 1) and self.next_options_expiry:
            return self.next_options_expiry
        return self.options_expiry

    def resolve_atm_options(self, index_ltp: float) -> List[str]:
        """Given current index LTP, resolve ATM±5 option keys (20 instruments) for trading expiry,
        and also current expiry if it is Mon/Tue (for Theta Engine)."""
        self.atm_strike = round(index_ltp / 50) * 50
        strikes_needed = [self.atm_strike + (i * 50) for i in range(-5, 6)]  # ATM-5 to ATM+5 = 11 strikes
        self.subscribed_strikes = set(strikes_needed)

        keys = []
        trading_exp = self.get_trading_expiry()
        
        # Subscribe to trading expiry strikes
        target_map = self.next_option_keys if trading_exp == self.next_options_expiry else self.option_keys
        for strike in strikes_needed:
            if strike in target_map:
                ce_key = target_map[strike].get("CE")
                pe_key = target_map[strike].get("PE")
                if ce_key:
                    keys.append(ce_key)
                if pe_key:
                    keys.append(pe_key)

        # On Mon/Tue, if trading_exp is next_options_expiry, we also need current_options_expiry keys for Theta Engine
        if trading_exp == self.next_options_expiry and self.options_expiry:
            for strike in strikes_needed:
                if strike in self.option_keys:
                    ce_key = self.option_keys[strike].get("CE")
                    pe_key = self.option_keys[strike].get("PE")
                    if ce_key and ce_key not in keys:
                        keys.append(ce_key)
                    if pe_key and pe_key not in keys:
                        keys.append(pe_key)

        logger.info(f"ATM={self.atm_strike} | Resolved {len(keys)} option instruments for trading expiry {trading_exp}")
        return keys

    def get_option_key(self, strike: int, opt_type: str) -> Optional[str]:
        trading_exp = self.get_trading_expiry()
        return self.get_option_key_for_expiry(strike, opt_type, trading_exp)

    def get_option_key_for_expiry(self, strike: int, opt_type: str, expiry: date) -> Optional[str]:
        """Returns option key for a strike and expiry."""
        if expiry == self.next_options_expiry:
            return self.next_option_keys.get(strike, {}).get(opt_type)
        return self.option_keys.get(strike, {}).get(opt_type)

    def get_all_subscription_keys(self, index_ltp: float) -> List[str]:
        """Returns all keys to subscribe on WebSocket."""
        keys = [self.index_key]
        keys.extend(self.stock_keys.values())
        keys.extend([f["key"] for f in self.future_keys])
        keys.extend(self.resolve_atm_options(index_ltp))
        return keys

    async def fetch_index_rest(self, access_token: str) -> float:
        """Fetch Nifty 50 Index LTP via REST API."""
        url = f"https://api.upstox.com/v2/market-quote/ltp?instrument_key={self.index_key}"
        headers = {
            "Accept": "application/json",
            "Authorization": f"Bearer {access_token}"
        }
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as session:
                async with session.get(url, headers=headers) as resp:
                    if resp.status == 200:
                        body = await resp.json()
                        data = body.get("data", {})
                        if data:
                            item = next(iter(data.values()))
                            return float(item.get("last_price", 0.0))
        except Exception as e:
            logger.error(f"Failed to fetch initial Index LTP via REST: {e}")
        return 0.0

    def get_near_future_key(self) -> Optional[str]:
        return self.future_keys[0]["key"] if self.future_keys else None

    def get_subscribed_strikes(self) -> List[int]:
        """Return the strikes currently subscribed around ATM."""
        return list(self.subscribed_strikes)

    # ---- Private Methods ----

    async def _download_master(self) -> List[Dict]:
        import pandas as pd
        today_str = datetime.now(IST).strftime('%Y-%m-%d')
        cache_file = f"upstox_nse_{today_str}.csv.gz"

        try:
            if os.path.exists(cache_file):
                logger.info(f"Using local CSV cache: {cache_file}")
                with open(cache_file, 'rb') as f:
                    content = f.read()
            else:
                logger.info(f"Downloading NSE master CSV (no cache for {today_str})...")
                timeout = aiohttp.ClientTimeout(total=90)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.get(self.MASTER_URL_CSV) as resp:
                        if resp.status != 200:
                            logger.error(f"CSV download failed: HTTP {resp.status}")
                            return []
                        content = await resp.read()
                        with open(cache_file, 'wb') as f:
                            f.write(content)
                        logger.info(f"CSV saved: {cache_file} ({len(content)/1024:.1f} KB)")

            df = pd.read_csv(io.BytesIO(content), compression='gzip', low_memory=False)
            logger.info(f"CSV parsed: {len(df)} instruments loaded.")
            return df.to_dict('records')
        except Exception as e:
            logger.error(f"Master CSV error: {e}", exc_info=True)
            return []

    def _resolve_stocks(self, instruments: List[Dict]):
        """Resolve NSE_EQ instrument keys for all 50 Nifty stocks."""
        for instr in instruments:
            key = str(instr.get("instrument_key", ""))
            symbol = str(instr.get("tradingsymbol", ""))
            name = str(instr.get("name", ""))
            i_type = str(instr.get("instrument_type", ""))

            # Capture Index last price
            if key == self.index_key:
                self.index_last_price = float(instr.get("last_price", 0))

            if not key.startswith("NSE_EQ|"):
                continue

            # Special mapping for TATAMOTORS (renamed to TMCV in recent Upstox feeds)
            if symbol == "TMCV":
                symbol = "TATAMOTORS"

            # Match by tradingsymbol (exact match for EQ segment)
            if i_type in ["EQ", "EQUITY"] and symbol in NIFTY_50_SYMBOLS:
                self.stock_keys[symbol] = key
            elif name in NIFTY_50_SYMBOLS and i_type in ["EQ", "EQUITY", ""]:
                if name not in self.stock_keys:
                    self.stock_keys[name] = key

    def _resolve_futures(self, instruments: List[Dict]):
        """Resolve nearest 3 NIFTY futures."""
        today_date = datetime.now(IST).date()
        candidates = []

        for instr in instruments:
            i_type = str(instr.get("instrument_type", ""))
            name = str(instr.get("name", ""))
            key = str(instr.get("instrument_key", ""))

            if name != "NIFTY" or i_type not in ["FUT", "FUTIDX"] or not key.startswith("NSE_FO|"):
                continue

            expiry_raw = instr.get("expiry")
            if not expiry_raw:
                continue

            try:
                if isinstance(expiry_raw, (int, float)):
                    exp_date = datetime.fromtimestamp(int(expiry_raw)/1000, tz=IST).date()
                else:
                    exp_date = datetime.strptime(str(expiry_raw)[:10], '%Y-%m-%d').date()

                if exp_date >= today_date:
                    candidates.append({
                        "key": key,
                        "expiry": exp_date,
                        "trading_symbol": str(instr.get("tradingsymbol", ""))
                    })
            except Exception:
                continue

        candidates.sort(key=lambda x: x["expiry"])
        self.future_keys = candidates[:3]

    def _resolve_options_expiries(self, instruments: List[Dict]) -> Tuple[Optional[date], Optional[date]]:
        """Find nearest and next valid NIFTY options expiry."""
        now_ist = datetime.now(IST)
        today = now_ist.date()
        cutoff_passed = now_ist.time() >= time(15, 30)

        valid_dates = set()
        for instr in instruments:
            i_type = str(instr.get("instrument_type", ""))
            o_type = str(instr.get("option_type", ""))
            name = str(instr.get("name", ""))

            opt_type = None
            if i_type in ["CE", "PE"]:
                opt_type = i_type
            elif i_type == "OPTIDX" and o_type in ["CE", "PE"]:
                opt_type = o_type

            if name == "NIFTY" and opt_type:
                expiry_raw = instr.get("expiry")
                if not expiry_raw:
                    continue
                try:
                    if isinstance(expiry_raw, (int, float)):
                        exp_dt = datetime.fromtimestamp(int(expiry_raw)/1000, tz=IST).date()
                    else:
                        exp_dt = datetime.strptime(str(expiry_raw)[:10], '%Y-%m-%d').date()
                    valid_dates.add(exp_dt)
                except Exception:
                    pass

        sorted_dates = []
        for exp in sorted(valid_dates):
            if exp == today and not cutoff_passed:
                sorted_dates.append(exp)
            elif exp > today:
                sorted_dates.append(exp)

        current_exp = sorted_dates[0] if len(sorted_dates) > 0 else None
        next_exp = sorted_dates[1] if len(sorted_dates) > 1 else None
        return current_exp, next_exp

    def _build_options_map(self, instruments: List[Dict], target_expiry: date, target_map: Dict):
        """Build strike -> {CE: key, PE: key} map for target expiry."""
        for instr in instruments:
            i_type = str(instr.get("instrument_type", ""))
            o_type = str(instr.get("option_type", ""))
            name = str(instr.get("name", ""))
            key = str(instr.get("instrument_key", ""))

            opt_type = None
            if i_type in ["CE", "PE"]:
                opt_type = i_type
            elif i_type == "OPTIDX" and o_type in ["CE", "PE"]:
                opt_type = o_type

            if name != "NIFTY" or not opt_type or not key.startswith("NSE_FO|"):
                continue

            expiry_raw = instr.get("expiry")
            if not expiry_raw:
                continue
            try:
                if isinstance(expiry_raw, (int, float)):
                    exp_date = datetime.fromtimestamp(int(expiry_raw)/1000, tz=IST).date()
                else:
                    exp_date = datetime.strptime(str(expiry_raw)[:10], '%Y-%m-%d').date()
            except Exception:
                continue

            if exp_date != target_expiry:
                continue

            strike_raw = instr.get("strike_price") or instr.get("strike")
            if strike_raw is None or str(strike_raw).lower() == 'nan':
                continue

            try:
                strike = int(float(strike_raw))
            except (ValueError, TypeError):
                continue

            if strike == 0:
                continue

            if strike not in target_map:
                target_map[strike] = {}
            target_map[strike][opt_type] = key

    def _log_summary(self):
        logger.info("=" * 60)
        logger.info("INSTRUMENT RESOLUTION SUMMARY")
        logger.info(f"  Index:   {self.index_key}")
        logger.info(f"  Stocks:  {len(self.stock_keys)}/50 resolved")
        missing = [s for s in NIFTY_50_SYMBOLS if s not in self.stock_keys]
        if missing:
            logger.warning(f"  Missing: {missing}")
        for f in self.future_keys:
            logger.info(f"  Future:  {f['trading_symbol']} ({f['key']}) exp={f['expiry']}")
        logger.info(f"  Options (Current): {len(self.option_keys)} strikes for expiry {self.current_options_expiry}")
        logger.info(f"  Options (Next):    {len(self.next_option_keys)} strikes for expiry {self.next_options_expiry}")
        logger.info(f"  Lot:     {self.lot_size}")
        logger.info("=" * 60)
