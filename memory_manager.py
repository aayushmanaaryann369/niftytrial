"""
PostgreSQL Memory Manager for Nifty 50 Swarm Arbitrage Bot
Separate tables for option BUY trades and SELL trades.
Swarm snapshot table for post-market analysis.
All timestamps strictly IST-enforced.
"""

import os
import logging
import json
from datetime import datetime, timedelta, timezone
import asyncpg

IST = timezone(timedelta(hours=5, minutes=30))

logger = logging.getLogger("SWARM.MemoryManager")


class SwarmMemoryManager:
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(SwarmMemoryManager, cls).__new__(cls)
            cls._instance.pool = None
        return cls._instance

    async def initialize(self):
        if self.pool is not None:
            return True

        db_url = os.environ.get("DATABASE_URL")
        if not db_url:
            logger.error("No DATABASE_URL found. Memory module disabled.")
            return False

        try:
            self.pool = await asyncpg.create_pool(db_url, min_size=1, max_size=5)
            await self._create_tables()
            logger.info("✓ Connected to PostgreSQL memory store (IST Enforced).")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            return False

    async def _create_tables(self):
        async with self.pool.acquire() as conn:
            # Option BUY trades table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS swarm_nifty_option_buys (
                    id SERIAL PRIMARY KEY,
                    entry_time TIMESTAMPTZ NOT NULL,
                    exit_time TIMESTAMPTZ,
                    direction VARCHAR(10),
                    option_type VARCHAR(5),
                    strike_price REAL,
                    instrument_key VARCHAR(100),
                    entry_price REAL,
                    exit_price REAL,
                    sl_price REAL,
                    entry_reason TEXT,
                    exit_reason TEXT,
                    pnl REAL,
                    group_scores TEXT,
                    arbitrage_context TEXT
                );
            """)

            # Option SELL trades table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS swarm_nifty_option_sells (
                    id SERIAL PRIMARY KEY,
                    entry_time TIMESTAMPTZ NOT NULL,
                    exit_time TIMESTAMPTZ,
                    direction VARCHAR(10),
                    option_type VARCHAR(5),
                    strike_price REAL,
                    instrument_key VARCHAR(100),
                    entry_price REAL,
                    exit_price REAL,
                    sl_price REAL,
                    entry_reason TEXT,
                    exit_reason TEXT,
                    pnl REAL,
                    group_scores TEXT,
                    arbitrage_context TEXT
                );
            """)

            # Expiry option selling (Theta Engine) trades table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS swarm_nifty_option_selling_expiry (
                    id SERIAL PRIMARY KEY,
                    trade_date DATE NOT NULL,
                    exit_date DATE,
                    ce_strike INT,
                    pe_strike INT,
                    ce_entry_price REAL,
                    pe_entry_price REAL,
                    ce_exit_price REAL,
                    pe_exit_price REAL,
                    ce_sl_price REAL,
                    pe_sl_price REAL,
                    ce_pnl REAL,
                    pe_pnl REAL,
                    total_pnl REAL,
                    ce_order_id VARCHAR(50),
                    pe_order_id VARCHAR(50),
                    ce_exit_order_id VARCHAR(50),
                    pe_exit_order_id VARCHAR(50),
                    ce_exit_reason TEXT,
                    pe_exit_reason TEXT,
                    atm_at_entry INT,
                    entry_time TIMESTAMPTZ,
                    exit_time TIMESTAMPTZ,
                    is_real_trade BOOLEAN DEFAULT FALSE,
                    notes TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_theta_trade_date ON swarm_nifty_option_selling_expiry(trade_date);
            """)

            # Swarm snapshot diagnostics table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS swarm_snapshots (
                    id SERIAL PRIMARY KEY,
                    ts TIMESTAMPTZ DEFAULT NOW(),
                    group1_score INT,
                    group2_score INT,
                    group3_score INT,
                    group4_score INT,
                    group5_score INT,
                    net_score INT,
                    verdict VARCHAR(20),
                    detail TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_swarm_snap_ts ON swarm_snapshots(ts);
            """)

    def _force_ist_digits(self, dt):
        """Forces the database to store IST digits by stripping the +05:30 offset
        and pretending it is UTC. This fixes the issue where external CSV exports
        show the time in +00:00 (UTC) instead of IST."""
        if dt is None:
            return None
        if dt.tzinfo:
            dt = dt.astimezone(IST)
        return dt.replace(tzinfo=timezone.utc)

    async def log_buy_trade(self, entry_time, exit_time, direction, option_type,
                            strike_price, instrument_key, entry_price, exit_price,
                            sl_price, entry_reason, exit_reason, pnl,
                            group_scores=None, arbitrage_context=None):
        if self.pool is None:
            return
        try:
            entry_time = self._force_ist_digits(entry_time)
            exit_time = self._force_ist_digits(exit_time)
            gs = json.dumps(group_scores) if group_scores else None
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO swarm_nifty_option_buys
                    (entry_time, exit_time, direction, option_type, strike_price,
                     instrument_key, entry_price, exit_price, sl_price,
                     entry_reason, exit_reason, pnl, group_scores, arbitrage_context)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                """, entry_time, exit_time, direction, option_type,
                     float(strike_price), instrument_key, float(entry_price),
                     float(exit_price), float(sl_price), entry_reason,
                     exit_reason, float(pnl), gs, arbitrage_context)
            logger.info("✓ BUY trade logged to PostgreSQL.")
        except Exception as e:
            logger.error(f"Log BUY trade error: {e}")

    async def log_sell_trade(self, entry_time, exit_time, direction, option_type,
                             strike_price, instrument_key, entry_price, exit_price,
                             sl_price, entry_reason, exit_reason, pnl,
                             group_scores=None, arbitrage_context=None):
        if self.pool is None:
            return
        try:
            entry_time = self._force_ist_digits(entry_time)
            exit_time = self._force_ist_digits(exit_time)
            gs = json.dumps(group_scores) if group_scores else None
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO swarm_nifty_option_sells
                    (entry_time, exit_time, direction, option_type, strike_price,
                     instrument_key, entry_price, exit_price, sl_price,
                     entry_reason, exit_reason, pnl, group_scores, arbitrage_context)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                """, entry_time, exit_time, direction, option_type,
                     float(strike_price), instrument_key, float(entry_price),
                     float(exit_price), float(sl_price), entry_reason,
                     exit_reason, float(pnl), gs, arbitrage_context)
            logger.info("✓ SELL trade logged to PostgreSQL.")
        except Exception as e:
            logger.error(f"Log SELL trade error: {e}")

    async def log_theta_entry(self, trade_date, ce_strike, pe_strike, ce_entry_price, pe_entry_price,
                              ce_sl_price, pe_sl_price, ce_order_id, pe_order_id, atm_at_entry, entry_time, is_real_trade=False):
        if self.pool is None:
            return
        try:
            entry_time = self._force_ist_digits(entry_time)
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO swarm_nifty_option_selling_expiry
                    (trade_date, ce_strike, pe_strike, ce_entry_price, pe_entry_price,
                     ce_sl_price, pe_sl_price, ce_order_id, pe_order_id, atm_at_entry, entry_time, is_real_trade)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                """, trade_date, ce_strike, pe_strike, float(ce_entry_price), float(pe_entry_price),
                     float(ce_sl_price), float(pe_sl_price), ce_order_id, pe_order_id, atm_at_entry, entry_time, is_real_trade)
            logger.info("✓ Theta Engine entry logged to PostgreSQL.")
        except Exception as e:
            logger.error(f"Log Theta entry error: {e}")

    async def log_theta_exit(self, trade_date, exit_date, ce_exit_price, pe_exit_price,
                             ce_pnl, pe_pnl, total_pnl, ce_exit_order_id, pe_exit_order_id,
                             ce_exit_reason, pe_exit_reason, exit_time):
        if self.pool is None:
            return
        try:
            exit_time = self._force_ist_digits(exit_time)
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    UPDATE swarm_nifty_option_selling_expiry
                    SET exit_date = $1,
                        ce_exit_price = $2,
                        pe_exit_price = $3,
                        ce_pnl = $4,
                        pe_pnl = $5,
                        total_pnl = $6,
                        ce_exit_order_id = $7,
                        pe_exit_order_id = $8,
                        ce_exit_reason = $9,
                        pe_exit_reason = $10,
                        exit_time = $11
                    WHERE trade_date = $12
                """, exit_date, float(ce_exit_price) if ce_exit_price is not None else None,
                     float(pe_exit_price) if pe_exit_price is not None else None,
                     float(ce_pnl) if ce_pnl is not None else None,
                     float(pe_pnl) if pe_pnl is not None else None,
                     float(total_pnl) if total_pnl is not None else None,
                     ce_exit_order_id, pe_exit_order_id, ce_exit_reason, pe_exit_reason,
                     exit_time, trade_date)
            logger.info("✓ Theta Engine exit updated in PostgreSQL.")
        except Exception as e:
            logger.error(f"Log Theta exit error: {e}")

    async def get_open_theta_trade(self, trade_date):
        if self.pool is None:
            return None
        try:
            async with self.pool.acquire() as conn:
                row = await conn.fetchrow("""
                    SELECT * FROM swarm_nifty_option_selling_expiry
                    WHERE trade_date = $1
                """, trade_date)
                return dict(row) if row else None
        except Exception as e:
            logger.error(f"Error fetching open Theta trade: {e}")
            return None

    async def log_swarm_snapshot(self, g1, g2, g3, g4, g5, net, verdict, detail=""):
        if self.pool is None:
            return
        try:
            now_ist = datetime.now(IST)
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    INSERT INTO swarm_snapshots
                    (ts, group1_score, group2_score, group3_score,
                     group4_score, group5_score, net_score, verdict, detail)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                """, now_ist, g1, g2, g3, g4, g5, net, verdict, detail[:500])
        except Exception as e:
            logger.debug(f"Snapshot log error: {e}")

    async def cleanup_old_snapshots(self):
        """Keep only last 2 hours of snapshot data."""
        if self.pool is None:
            return
        cutoff = datetime.now(IST) - timedelta(hours=2)
        try:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM swarm_snapshots WHERE ts < $1", cutoff
                )
        except Exception:
            pass
