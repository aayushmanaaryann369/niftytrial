import asyncio
import logging
import datetime
from datetime import datetime as dt, timedelta, timezone, time as dtime
from typing import Optional, Dict
import os
import yaml
import json
import concurrent.futures

import bot_config
from paper_trader import ActiveTrade
from api_helper import Order

IST = timezone(timedelta(hours=5, minutes=30))
logger = logging.getLogger("SWARM.ThetaEngine")

class ThetaExpiryEngine:
    def __init__(self, resolver, paper_trader, real_trader, mem):
        self.resolver = resolver
        self.paper_trader = paper_trader
        self.real_trader = real_trader
        self.mem = mem

        # Active trade state (in-memory)
        self.trade_date: Optional[datetime.date] = None
        self.ce_strike: Optional[int] = None
        self.pe_strike: Optional[int] = None
        
        self.ce_entry_price: Optional[float] = None
        self.pe_entry_price: Optional[float] = None
        
        self.ce_sl_price: Optional[float] = None
        self.pe_sl_price: Optional[float] = None
        
        self.ce_exit_price: Optional[float] = None
        self.pe_exit_price: Optional[float] = None
        
        self.ce_order_id: Optional[str] = None
        self.pe_order_id: Optional[str] = None
        
        self.ce_exit_order_id: Optional[str] = None
        self.pe_exit_order_id: Optional[str] = None
        
        self.ce_open = False
        self.pe_open = False
        
        self.atm_at_entry: Optional[int] = None
        self.entry_time: Optional[dt] = None
        self.is_real_trade = False

    async def run(self):
        """Main coroutine for the Expiry Theta Option Selling Engine."""
        logger.info("ThetaExpiryEngine loop started.")
        
        while True:
            await asyncio.sleep(5.0)
            now_ist = dt.now(IST)
            weekday = now_ist.weekday()

            # Theta Engine operates only on Monday (0) and Tuesday (1)
            if weekday not in (0, 1):
                continue

            # Compute Monday date for tracking
            if weekday == 0:
                monday_date = now_ist.date()
            else:
                monday_date = now_ist.date() - timedelta(days=1)

            # 1. Recovery Check: if state is not loaded, check DB
            if self.trade_date != monday_date:
                logger.info(f"Checking database for open Theta trade for week of {monday_date}...")
                open_trade = await self.mem.get_open_theta_trade(monday_date)
                if open_trade:
                    logger.info(f"Restored open Theta trade from DB: CE={open_trade['ce_strike']} PE={open_trade['pe_strike']}")
                    self.trade_date = monday_date
                    self.ce_strike = open_trade['ce_strike']
                    self.pe_strike = open_trade['pe_strike']
                    self.ce_entry_price = open_trade['ce_entry_price']
                    self.pe_entry_price = open_trade['pe_entry_price']
                    self.ce_sl_price = open_trade['ce_sl_price']
                    self.pe_sl_price = open_trade['pe_sl_price']
                    self.ce_order_id = open_trade['ce_order_id']
                    self.pe_order_id = open_trade['pe_order_id']
                    self.atm_at_entry = open_trade['atm_at_entry']
                    self.entry_time = open_trade['entry_time']
                    self.is_real_trade = open_trade['is_real_trade']
                    self.ce_exit_price = open_trade['ce_exit_price']
                    self.pe_exit_price = open_trade['pe_exit_price']
                    
                    self.ce_open = (self.ce_exit_price is None)
                    self.pe_open = (self.pe_exit_price is None)
                else:
                    self.trade_date = monday_date
                    self.ce_open = False
                    self.pe_open = False

            # 2. Entry Logic (Monday morning 09:15 to 09:30 IST)
            if weekday == 0 and not self.ce_open and not self.pe_open and self.ce_exit_price is None and self.pe_exit_price is None:
                current_time = now_ist.time()
                if dtime(9, 15) <= current_time <= dtime(9, 30):
                    await self._enter_positions(monday_date)

            # 3. Active Position Monitoring
            if self.ce_open or self.pe_open:
                await self._monitor_positions(now_ist)

    async def _enter_positions(self, monday_date):
        """Place entry short orders for CE and PE ATM±5 strikes of current week expiry."""
        logger.info("Initializing Theta Expiry short entry...")
        
        # Resolve Index LTP
        index_ltp = 0.0
        for _ in range(5):
            index_ltp = float(self.paper_trader.state_cache.get(self.resolver.index_key, {}).get("ltp", 0.0))
            if index_ltp > 0:
                break
            await asyncio.sleep(1.0)
            
        if index_ltp <= 0:
            logger.error("Theta Engine: Index LTP not available. Retrying next tick.")
            return

        self.atm_at_entry = int(round(index_ltp / 50.0) * 50)
        self.ce_strike = self.atm_at_entry + 250
        self.pe_strike = self.atm_at_entry - 250
        
        current_expiry = self.resolver.current_options_expiry
        if not current_expiry:
            logger.error("Theta Engine: Options expiry not resolved.")
            return

        ce_key = self.resolver.get_option_key_for_expiry(self.ce_strike, "CE", current_expiry)
        pe_key = self.resolver.get_option_key_for_expiry(self.pe_strike, "PE", current_expiry)

        if not ce_key or not pe_key:
            logger.error(f"Theta Engine: Could not find keys for CE={self.ce_strike} or PE={self.pe_strike}")
            return

        # Fetch premium prices prioritizing Shoonya cache/REST
        ce_entry = await self._get_exit_ltp(ce_key, self.ce_strike, "CE", current_expiry)
        pe_entry = await self._get_exit_ltp(pe_key, self.pe_strike, "PE", current_expiry)

        if not ce_entry or not pe_entry or ce_entry <= 0 or pe_entry <= 0:
            logger.error(f"Theta Engine: Invalid entry premiums. CE={ce_entry} PE={pe_entry}")
            return

        self.ce_entry_price = ce_entry
        self.pe_entry_price = pe_entry
        self.ce_sl_price = round(ce_entry * 1.50, 2)  # 50% max loss
        self.pe_sl_price = round(pe_entry * 1.50, 2)

        self.entry_time = dt.now(IST)
        self.is_real_trade = bot_config.REAL_TRADING_ENABLED and bot_config.OPTION_SELLING_ENABLED

        logger.info(f"Theta Entry resolved: CE {self.ce_strike} @ {ce_entry:.2f} (SL={self.ce_sl_price:.2f}), PE {self.pe_strike} @ {pe_entry:.2f} (SL={self.pe_sl_price:.2f})")

        # Order placement
        ce_order_id = "PAPER"
        pe_order_id = "PAPER"

        if self.is_real_trade and self.real_trader and self.real_trader.api:
            ce_sym = self.real_trader._get_shoonya_symbol(self.ce_strike, "CE", current_expiry)
            pe_sym = self.real_trader._get_shoonya_symbol(self.pe_strike, "PE", current_expiry)
            
            if ce_sym and pe_sym:
                logger.info(f"Placing basket SELL orders: {ce_sym} @ {ce_entry:.2f}, {pe_sym} @ {pe_entry:.2f}...")
                
                # Execute basket using thread pool executor
                orders = [
                    Order(
                        buy_or_sell='S',
                        product_type='I',
                        exchange='NFO',
                        tradingsymbol=ce_sym,
                        price_type='LMT',
                        quantity=self.resolver.lot_size,
                        price=round(ce_entry - 0.50, 2), # Aggressive sell limit
                        trigger_price=0.0,
                        remarks='theta_basket_ce'
                    ),
                    Order(
                        buy_or_sell='S',
                        product_type='I',
                        exchange='NFO',
                        tradingsymbol=pe_sym,
                        price_type='LMT',
                        quantity=self.resolver.lot_size,
                        price=round(pe_entry - 0.50, 2), # Aggressive sell limit
                        trigger_price=0.0,
                        remarks='theta_basket_pe'
                    )
                ]
                
                loop = asyncio.get_event_loop()
                def _place():
                    res_ce = self.real_trader.api.placeOrder(orders[0])
                    res_pe = self.real_trader.api.placeOrder(orders[1])
                    return res_ce, res_pe

                res_ce, res_pe = await loop.run_in_executor(None, _place)
                
                if res_ce and isinstance(res_ce, dict) and res_ce.get('stat') == 'Ok':
                    ce_order_id = res_ce.get('norenordno', 'REAL_OK')
                else:
                    logger.error(f"CE Short order failed: {res_ce}")
                    
                if res_pe and isinstance(res_pe, dict) and res_pe.get('stat') == 'Ok':
                    pe_order_id = res_pe.get('norenordno', 'REAL_OK')
                else:
                    logger.error(f"PE Short order failed: {res_pe}")

        self.ce_order_id = ce_order_id
        self.pe_order_id = pe_order_id
        self.ce_open = True
        self.pe_open = True

        # Log to DB
        await self.mem.log_theta_entry(
            trade_date=monday_date,
            ce_strike=self.ce_strike,
            pe_strike=self.pe_strike,
            ce_entry_price=self.ce_entry_price,
            pe_entry_price=self.pe_entry_price,
            ce_sl_price=self.ce_sl_price,
            pe_sl_price=self.pe_sl_price,
            ce_order_id=self.ce_order_id,
            pe_order_id=self.pe_order_id,
            atm_at_entry=self.atm_at_entry,
            entry_time=self.entry_time,
            is_real_trade=self.is_real_trade
        )

    async def _monitor_positions(self, now_ist):
        """Monitor active legs, apply 50% hard SL and Tuesday 15:25 force exit."""
        current_expiry = self.resolver.current_options_expiry
        ce_key = self.resolver.get_option_key_for_expiry(self.ce_strike, "CE", current_expiry)
        pe_key = self.resolver.get_option_key_for_expiry(self.pe_strike, "PE", current_expiry)

        # Tuesday Force Exit check
        is_tuesday_exit = (now_ist.weekday() == 1 and now_ist.time() >= dtime(15, 25))
        
        # 1. Monitor CE
        if self.ce_open:
            ce_ltp = await self._get_exit_ltp(ce_key, self.ce_strike, "CE", current_expiry)
            if ce_ltp:
                if is_tuesday_exit:
                    await self._exit_leg("CE", ce_ltp, "Tuesday_Force_Exit")
                elif ce_ltp >= self.ce_sl_price:
                    await self._exit_leg("CE", ce_ltp, f"Hard_SL @ {ce_ltp:.2f} (SL={self.ce_sl_price:.2f})")

        # 2. Monitor PE
        if self.pe_open:
            pe_ltp = await self._get_exit_ltp(pe_key, self.pe_strike, "PE", current_expiry)
            if pe_ltp:
                if is_tuesday_exit:
                    await self._exit_leg("PE", pe_ltp, "Tuesday_Force_Exit")
                elif pe_ltp >= self.pe_sl_price:
                    await self._exit_leg("PE", pe_ltp, f"Hard_SL @ {pe_ltp:.2f} (SL={self.pe_sl_price:.2f})")

    async def _exit_leg(self, leg_type: str, exit_price: float, reason: str):
        """Exit an active CE or PE leg: buy to close."""
        logger.info(f"🚪 Theta Engine: Exiting {leg_type} leg. Reason: {reason}")
        
        current_expiry = self.resolver.current_options_expiry
        exit_order_id = "PAPER"

        if self.is_real_trade and self.real_trader and self.real_trader.api:
            sym = self.real_trader._get_shoonya_symbol(
                self.ce_strike if leg_type == "CE" else self.pe_strike,
                leg_type,
                current_expiry
            )
            if sym:
                logger.info(f"Placing live cover BUY order to close {leg_type} leg: {sym}...")
                order = Order(
                    buy_or_sell='B',
                    product_type='I',
                    exchange='NFO',
                    tradingsymbol=sym,
                    price_type='LMT',
                    quantity=self.resolver.lot_size,
                    price=round(exit_price + 0.50, 2), # Aggressive buy limit
                    trigger_price=0.0,
                    remarks='theta_exit'
                )
                loop = asyncio.get_event_loop()
                def _place():
                    return self.real_trader.api.placeOrder(order)
                
                res = await loop.run_in_executor(None, _place)
                if res and isinstance(res, dict) and res.get('stat') == 'Ok':
                    exit_order_id = res.get('norenordno', 'REAL_OK')
                else:
                    logger.error(f"Failed to place cover BUY order: {res}")

        # Update in-memory state
        if leg_type == "CE":
            self.ce_open = False
            self.ce_exit_price = exit_price
            self.ce_exit_order_id = exit_order_id
            ce_pnl = (self.ce_entry_price - exit_price) * self.resolver.lot_size
            pe_pnl = 0.0 if self.pe_open or self.pe_exit_price is None else (self.pe_entry_price - self.pe_exit_price) * self.resolver.lot_size
        else:
            self.pe_open = False
            self.pe_exit_price = exit_price
            self.pe_exit_order_id = exit_order_id
            pe_pnl = (self.pe_entry_price - exit_price) * self.resolver.lot_size
            ce_pnl = 0.0 if self.ce_open or self.ce_exit_price is None else (self.ce_entry_price - self.ce_exit_price) * self.resolver.lot_size

        total_pnl = ce_pnl + pe_pnl

        # Log exit to DB
        await self.mem.log_theta_exit(
            trade_date=self.trade_date,
            exit_date=dt.now(IST).date(),
            ce_exit_price=self.ce_exit_price,
            pe_exit_price=self.pe_exit_price,
            ce_pnl=ce_pnl if not self.ce_open else None,
            pe_pnl=pe_pnl if not self.pe_open else None,
            total_pnl=total_pnl if (not self.ce_open and not self.pe_open) else None,
            ce_exit_order_id=self.ce_exit_order_id,
            pe_exit_order_id=self.pe_exit_order_id,
            ce_exit_reason=reason if leg_type == "CE" else None,
            pe_exit_reason=reason if leg_type == "PE" else None,
            exit_time=dt.now(IST)
        )

    async def _get_exit_ltp(self, instrument_key: str, strike: int, opt_type: str, expiry: datetime.date) -> Optional[float]:
        """Fetch real market LTP prioritizing Shoonya WS cache -> REST -> Upstox cache."""
        if self.real_trader:
            ltp = self.real_trader._get_shoonya_ltp(strike, opt_type, expiry)
            if ltp and ltp > 0:
                return ltp
            try:
                rest_ltp = await self.real_trader._get_shoonya_rest_ltp(strike, opt_type, expiry)
                if rest_ltp and rest_ltp > 0:
                    return rest_ltp
            except Exception:
                pass

        # Fallback to Upstox cache
        if self.paper_trader:
            entry = self.paper_trader.state_cache.get(instrument_key, {})
            ltp = float(entry.get("ltp", 0.0))
            if ltp > 0:
                return ltp

        return None
