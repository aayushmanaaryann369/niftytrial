"""
app.py — Web Dashboard for NIFTY 50 Swarm Arbitrage Bot.

Entry point: python app.py
  - Starts SwarmController in a background daemon thread.
  - Starts RealTrader monitor_loop inside the bot's asyncio event loop.
  - Serves a glassmorphism aiohttp dashboard on port 7860.

Design adapted from AUTONOMOUS HFT bot app.py.
ALL variable names corrected for this bot's architecture:
  - No bot_instance.active_positions (AUTONOMOUS)
  - Uses paper_trader.buy_trade / sell_trade (Swarm)
  - No config.REAL_TRADING — uses bot_config.REAL_TRADING_ENABLED (new)
  - No phase enum — uses ws_engine.is_connected bool
  - No VIX — N/A for this bot
  - No pipeline.last_score — uses G1-G6 combined net from trade group_scores
"""

import asyncio
import logging
import os
import platform
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import yaml
from aiohttp import web

import bot_config
from main_swarm import SwarmController
from realtrade import RealTrader

IST = timezone(timedelta(hours=5, minutes=30))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
logging.getLogger("websockets").setLevel(logging.WARNING)
logger = logging.getLogger("SWARM.App")

# ── Globals ───────────────────────────────────────────────────────────────────
swarm_instance: Optional[SwarmController] = None
real_trader_instance: Optional[RealTrader] = None
_bot_thread: Optional[threading.Thread] = None

CRED_PATH = os.path.join(os.path.dirname(__file__), "cred.yml")


# ── Port cleanup ──────────────────────────────────────────────────────────────

def kill_port_holder(port: int) -> None:
    """Kill any process holding the target port (cross-platform)."""
    if platform.system() == "Windows":
        try:
            cmd = (
                f'for /f "tokens=5" %a in '
                f'(\'netstat -aon ^| findstr :{port}\') do taskkill /F /PID %a'
            )
            subprocess.run(cmd, shell=True, capture_output=True)
        except Exception:
            pass
    else:
        try:
            subprocess.run(
                ["fuser", "-k", f"{port}/tcp"],
                capture_output=True,
            )
        except Exception:
            pass


# ── Bot thread ────────────────────────────────────────────────────────────────

def bootstrap_credentials() -> None:
    """Generate local cred.yml from environment variables if missing."""
    cred_path = os.path.join(os.path.dirname(__file__), "cred.yml")
    if os.path.exists(cred_path):
        logger.info("cred.yml already exists locally.")
        return

    # Check env variables
    uid = os.environ.get("SHOONYA_USER_ID") or os.environ.get("UID")
    password = os.environ.get("SHOONYA_PASSWORD")
    twoFA = os.environ.get("SHOONYA_TWOFA")
    client_id = os.environ.get("SHOONYA_CLIENT_ID") or (uid + "_U" if uid else "")
    secret_code = os.environ.get("SHOONYA_SECRET_CODE") or os.environ.get("SHOONYA_API_SECRET")
    access_token = os.environ.get("SHOONYA_ACCESS_TOKEN") or ""

    if not (uid and password and twoFA and secret_code):
        logger.warning("Shoonya credentials missing from environment. Automated login may fail.")
        return

    cred = {
        "Access_token": access_token,
        "Account_ID": uid,
        "Secret_Code": secret_code,
        "UID": uid,
        "api_secret": secret_code,
        "client_id": client_id,
        "imei": "abc1234",
        "oauth_url": "https://api.shoonya.com/OAuthlogin/authorize/oauth",
        "password": password,
        "public_ip": os.environ.get("ip", "64.137.96.74"),
        "superToken": access_token,
        "twoFA": twoFA,
        "userid": uid,
        "vendor_code": client_id,
    }

    try:
        with open(cred_path, "w") as f:
            yaml.safe_dump(cred, f)
        logger.info("✓ Bootstrapped cred.yml successfully from HF space secrets.")
    except Exception as e:
        logger.error("Failed to write bootstrapped cred.yml: %s", e)


def run_swarm_in_background() -> None:
    """
    Runs SwarmController + RealTrader.monitor_loop() in a background thread.
    All asyncio concurrency is inside this thread's event loop.
    """
    global swarm_instance, real_trader_instance

    # Auto-generate cred.yml from HF secrets if not present
    bootstrap_credentials()

    if platform.system() == "Windows":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    swarm_instance = SwarmController()

    async def _run():
        global real_trader_instance

        # ── Boot swarm ─────────────────────────────────────────────────────
        if not await swarm_instance.boot_sequence():
            logger.error("SwarmController boot failed. Bot thread exiting.")
            return

        real_trader_instance = swarm_instance.real_trader

        logger.info(
            "=== REAL_TRADING_ENABLED=%s | OPTION_SELLING_ENABLED=%s ===",
            bot_config.REAL_TRADING_ENABLED,
            bot_config.OPTION_SELLING_ENABLED,
        )

        # ── Run all coroutines concurrently ────────────────────────────────
        tasks = [
            swarm_instance.ws_engine.listen(),
            swarm_instance.evaluation_loop(),
            swarm_instance._housekeeping(),
            real_trader_instance.monitor_loop(),
            real_trader_instance._ws_keepalive_loop(),
            real_trader_instance._position_sync_loop(),
        ]
        if swarm_instance.theta_engine:
            tasks.append(swarm_instance.theta_engine.run())

        await asyncio.gather(*tasks)

    try:
        loop.run_until_complete(_run())
    except Exception as e:
        logger.exception("Bot thread crashed: %s", e)
    finally:
        logger.warning("Bot thread exiting.")


# ── API Endpoints ─────────────────────────────────────────────────────────────

async def health_check(request: web.Request) -> web.Response:
    """Always 200 — HuggingFace / uptime probe. Never depends on bot state."""
    return web.Response(text="SWARM_ACTIVE", status=200)


async def api_status(request: web.Request) -> web.Response:
    """JSON status endpoint polled every 2s by dashboard JS."""
    now_ist = datetime.now(IST)
    ts      = now_ist.strftime("%H:%M:%S")

    # ── Bot not yet booted ─────────────────────────────────────────────────
    if swarm_instance is None:
        return web.json_response({
            "status": "starting",
            "ist_time": ts,
            "ws_connected": False,
            "real_trading": bot_config.REAL_TRADING_ENABLED,
            "option_selling": bot_config.OPTION_SELLING_ENABLED,
            "shoonya_connected": bot_config.SHOONYA_CONNECTED,
            "bot_thread_alive": _bot_thread.is_alive() if _bot_thread else False,
            "message": "Booting SwarmController…",
        })

    ws    = swarm_instance.ws_engine
    pt    = swarm_instance.paper_trader    # May be None pre-boot
    res   = swarm_instance.resolver
    cache = ws.state_cache

    # ── Pre-market / WS not connected ─────────────────────────────────────
    if not ws.is_connected or pt is None:
        t         = now_ist.time()
        mins_left = max(0, (9 * 60 + 15) - (t.hour * 60 + t.minute))
        return web.json_response({
            "status": "waiting",
            "ist_time": ts,
            "ws_connected": ws.is_connected,
            "real_trading": bot_config.REAL_TRADING_ENABLED,
            "option_selling": bot_config.OPTION_SELLING_ENABLED,
            "shoonya_connected": bot_config.SHOONYA_CONNECTED,
            "bot_thread_alive": _bot_thread.is_alive() if _bot_thread else False,
            "message": (
                f"Pre-market. Market opens in ~{mins_left} min"
                if mins_left > 0
                else "WebSocket connecting…"
            ),
        })

    # ── Active session ─────────────────────────────────────────────────────
    index_ltp = float(cache.get(res.index_key, {}).get("ltp", 0.0))

    # ── Active BUY trade payload ───────────────────────────────────────────
    active_buy = None
    if pt.buy_trade:
        tr      = pt.buy_trade
        cur_ltp = float(cache.get(tr.instrument_key, {}).get("ltp", tr.entry_price))
        hold_s  = (now_ist - tr.entry_time).total_seconds()
        pnl_rs  = (cur_ltp - tr.entry_price) * res.lot_size

        # Mirror latest scores from active trade for dashboard display
        if tr.group_scores:
            bot_config.LAST_G_SCORES  = dict(tr.group_scores)
            bot_config.LAST_NET_SCORE = sum(tr.group_scores.values())
        bot_config.LAST_DIRECTION = tr.direction

        active_buy = {
            "option_type":    tr.option_type,
            "direction":      tr.direction,
            "strike":         tr.strike_price,
            "entry_price":    tr.entry_price,
            "current_price":  round(cur_ltp, 2),
            "pnl_rs":         round(pnl_rs, 2),
            "trailing_sl":    tr.trailing_sl,
            "active_sl":      round(tr.trailing_sl, 2) if tr.trailing_sl else round(tr.entry_price * (1 - pt.BUY_HARD_SL_PCT), 2),
            "is_trailing":    bool(tr.trailing_sl),
            "peak":           tr.peak,
            "entry_reason":   tr.entry_reason,
            "arb_context":    tr.arb_context,
            "hold_mins":      round(hold_s / 60, 1),
            "reversal_ticks": tr.reversal_tick_count,
            "real_order_id":  bot_config.LAST_BUY_ORDER_ID,
            "real_fill_price":bot_config.LAST_BUY_FILL_PRICE,
        }

    # ── Active SELL trade payload ──────────────────────────────────────────
    active_sell = None
    if pt.sell_trade:
        tr      = pt.sell_trade
        cur_ltp = float(cache.get(tr.instrument_key, {}).get("ltp", tr.entry_price))
        hold_s  = (now_ist - tr.entry_time).total_seconds()
        locked  = hold_s < pt.SELL_MIN_HOLD_SECONDS
        pnl_rs  = (tr.entry_price - cur_ltp) * res.lot_size  # SELL: fall = profit

        if tr.group_scores and not active_buy:
            bot_config.LAST_G_SCORES  = dict(tr.group_scores)
            bot_config.LAST_NET_SCORE = sum(tr.group_scores.values())
        if not active_buy:
            bot_config.LAST_DIRECTION = tr.direction

        active_sell = {
            "option_type":      tr.option_type,
            "direction":        tr.direction,
            "strike":           tr.strike_price,
            "entry_price":      tr.entry_price,
            "current_price":    round(cur_ltp, 2),
            "trough":           tr.trough,
            "pnl_rs":           round(pnl_rs, 2),
            "trailing_sl":      tr.trailing_sl,
            "active_sl":        round(tr.trailing_sl, 2) if tr.trailing_sl else round(tr.entry_price * (1 + pt.SELL_CATASTROPHIC_SL_PCT), 2),
            "is_trailing":      bool(tr.trailing_sl),
            "entry_reason":     tr.entry_reason,
            "arb_context":      tr.arb_context,
            "hold_mins":        round(hold_s / 60, 1),
            "locked":           locked,
            "lock_remaining_s": max(0, int(pt.SELL_MIN_HOLD_SECONDS - hold_s)) if locked else 0,
            "reversal_ticks":   tr.reversal_tick_count,
            "real_order_id":    bot_config.LAST_SELL_ORDER_ID,
            "real_fill_price":  bot_config.LAST_SELL_FILL_PRICE,
        }

    # ── Theta Engine payload ────────────────────────────────────────────────
    theta_engine_active = False
    theta_payload = None
    if swarm_instance and swarm_instance.theta_engine:
        te = swarm_instance.theta_engine
        theta_engine_active = True
        
        # Calculate current PnL for active CE/PE
        ce_cur_price = None
        ce_pnl = None
        if te.ce_open:
            current_expiry = res.current_options_expiry
            ce_key = res.get_option_key_for_expiry(te.ce_strike, "CE", current_expiry)
            if ce_key in cache:
                ce_cur_price = float(cache[ce_key].get("ltp", te.ce_entry_price))
                ce_pnl = (te.ce_entry_price - ce_cur_price) * res.lot_size
        elif te.ce_exit_price is not None:
            ce_cur_price = te.ce_exit_price
            ce_pnl = (te.ce_entry_price - te.ce_exit_price) * res.lot_size

        pe_cur_price = None
        pe_pnl = None
        if te.pe_open:
            current_expiry = res.current_options_expiry
            pe_key = res.get_option_key_for_expiry(te.pe_strike, "PE", current_expiry)
            if pe_key in cache:
                pe_cur_price = float(cache[pe_key].get("ltp", te.pe_entry_price))
                pe_pnl = (te.pe_entry_price - pe_cur_price) * res.lot_size
        elif te.pe_exit_price is not None:
            pe_cur_price = te.pe_exit_price
            pe_pnl = (te.pe_entry_price - te.pe_exit_price) * res.lot_size

        total_pnl = (ce_pnl or 0.0) + (pe_pnl or 0.0)

        theta_payload = {
            "ce_strike": te.ce_strike,
            "pe_strike": te.pe_strike,
            "ce_entry": te.ce_entry_price,
            "pe_entry": te.pe_entry_price,
            "ce_current": ce_cur_price,
            "pe_current": pe_cur_price,
            "ce_sl": te.ce_sl_price,
            "pe_sl": te.pe_sl_price,
            "ce_open": te.ce_open,
            "pe_open": te.pe_open,
            "ce_order_id": te.ce_order_id,
            "pe_order_id": te.pe_order_id,
            "ce_pnl": round(ce_pnl, 2) if ce_pnl is not None else None,
            "pe_pnl": round(pe_pnl, 2) if pe_pnl is not None else None,
            "total_pnl": round(total_pnl, 2) if (ce_pnl is not None or pe_pnl is not None) else None,
            "entry_time": te.entry_time.strftime("%H:%M:%S") if te.entry_time else None,
            "is_real_trade": te.is_real_trade,
        }

    return web.json_response({
        "status":           "active",
        "ist_time":         ts,
        "ws_connected":     ws.is_connected,
        "ws_cache_size":    len(cache),
        "bot_thread_alive": _bot_thread.is_alive() if _bot_thread else False,
        "real_trading":     bot_config.REAL_TRADING_ENABLED,
        "option_selling":   bot_config.OPTION_SELLING_ENABLED,
        "shoonya_connected":bot_config.SHOONYA_CONNECTED,
        "index_ltp":        index_ltp,
        "atm_strike":       res.atm_strike,
        "lot_size":         res.lot_size,
        "options_expiry":   str(res.options_expiry) if res.options_expiry else "N/A",
        "trading_expiry":   str(res.get_trading_expiry()) if res else "N/A",
        "daily_trades":     swarm_instance.decision_engine._daily_trade_count,
        "session_wins":     bot_config.SESSION_WINS,
        "session_losses":   bot_config.SESSION_LOSSES,
        "session_pnl_rs":   round(bot_config.SESSION_PNL_RS, 2),
        "last_net_score":   bot_config.LAST_NET_SCORE,
        "last_direction":   bot_config.LAST_DIRECTION,
        "group_scores":     bot_config.LAST_G_SCORES,
        "last_order_status":bot_config.LAST_ORDER_STATUS,
        "orphan_positions": bot_config.ORPHAN_POSITIONS,
        "active_buy":       active_buy,
        "active_sell":      active_sell,
        "theta_engine_active": theta_engine_active,
        "theta_data":          theta_payload,
    })


async def toggle_trading(request: web.Request) -> web.Response:
    """Toggle REAL_TRADING_ENABLED and redirect to dashboard."""
    bot_config.REAL_TRADING_ENABLED = not bot_config.REAL_TRADING_ENABLED
    state = "LIVE" if bot_config.REAL_TRADING_ENABLED else "PAPER"
    logger.warning("⚡ REAL_TRADING_ENABLED → %s", state)
    raise web.HTTPFound("/")


async def toggle_selling(request: web.Request) -> web.Response:
    """Toggle OPTION_SELLING_ENABLED and redirect to dashboard."""
    bot_config.OPTION_SELLING_ENABLED = not bot_config.OPTION_SELLING_ENABLED
    state = "ON" if bot_config.OPTION_SELLING_ENABLED else "OFF"
    logger.warning("⚡ OPTION_SELLING_ENABLED → %s", state)
    raise web.HTTPFound("/")


async def save_supertoken(request: web.Request) -> web.Response:
    """
    Receive supertoken from dashboard form (manual override).
    Writes to cred.yml and hot-reloads into RealTrader session.
    uid/actid are always read from cred.yml (auto-populated by shoonya_login.py).
    """
    data  = await request.post()
    token = str(data.get("supertoken", "")).strip()

    if not token:
        raise web.HTTPFound("/")

    # Read uid from cred.yml (auto-login already wrote it there)
    uid = bot_config.SHOONYA_USER_ID
    try:
        cred = {}
        if os.path.exists(CRED_PATH):
            with open(CRED_PATH, "r") as f:
                cred = yaml.safe_load(f) or {}
        uid = str(cred.get("userid", cred.get("UID", uid))).strip() or uid
    except Exception:
        pass

    # Update runtime state
    bot_config.SHOONYA_SUPERTOKEN = token
    bot_config.SHOONYA_USER_ID    = uid
    bot_config.SHOONYA_ACCOUNT_ID = uid

    # Persist to cred.yml
    try:
        cred["superToken"] = token
        with open(CRED_PATH, "w") as f:
            yaml.dump(cred, f, default_flow_style=False)
        logger.info("SuperToken manually saved to cred.yml (uid=%s)", uid)
    except Exception as e:
        logger.error("cred.yml write error: %s", e)

    # Hot-reload into live RealTrader session
    if real_trader_instance:
        ok = real_trader_instance.update_supertoken(token, uid, uid)
        logger.info("SuperToken hot-reload: %s", "OK" if ok else "FAILED")

    raise web.HTTPFound("/")


# ── Dashboard HTML ────────────────────────────────────────────────────────────

async def dashboard(request: web.Request) -> web.Response:
    """Serve the glassmorphism HTML dashboard."""
    rt_on    = bot_config.REAL_TRADING_ENABLED
    sell_on  = bot_config.OPTION_SELLING_ENABLED
    shoonya  = bot_config.SHOONYA_CONNECTED

    mode_label  = "LIVE TRADING" if rt_on  else "PAPER TRADING"
    mode_color  = "#f43f5e"       if rt_on  else "#0ea5e9"
    sell_label  = "SELL ON"       if sell_on else "SELL OFF"
    sell_color  = "#10b981"       if sell_on else "#f59e0b"
    shoo_label  = "SHOONYA ✓"    if shoonya else "SHOONYA ✗"
    shoo_color  = "#10b981"       if shoonya else "#6b7280"
    pulse_color = ("rgba(244,63,94,0.4)"
                   if rt_on else "rgba(14,165,233,0.4)")

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width,initial-scale=1.0">
  <title>REAL_SWARM Console</title>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&family=Outfit:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {{
      --bg:      #030712;
      --panel:   rgba(17,24,39,0.75);
      --border:  rgba(255,255,255,0.06);
      --t1:      #f9fafb;
      --t2:      #9ca3af;
      --emerald: #10b981;
      --rose:    #f43f5e;
      --blue:    #0ea5e9;
      --amber:   #f59e0b;
      --purple:  #8b5cf6;
    }}
    *{{ box-sizing:border-box; margin:0; padding:0; }}
    body {{
      font-family:'Inter',sans-serif;
      background-color:var(--bg);
      background-image:radial-gradient(ellipse at 50% -10%, #1e1b4b 0%, #030712 65%);
      color:var(--t1);
      padding:24px 28px;
      min-height:100vh;
      display:flex; flex-direction:column; gap:20px;
    }}

    /* ── Header ─────────────────────────────────────────── */
    header {{
      display:flex; align-items:center;
      justify-content:space-between;
      border-bottom:1px solid var(--border);
      padding-bottom:18px;
    }}
    .brand h1 {{
      font-family:'Outfit',sans-serif; font-size:28px; font-weight:800;
      background:linear-gradient(135deg,#f9fafb 0%,#9ca3af 100%);
      -webkit-background-clip:text; -webkit-text-fill-color:transparent;
      letter-spacing:-0.5px;
    }}
    .brand p {{ font-size:13px; color:var(--t2); margin-top:3px; }}
    .header-right {{ display:flex; align-items:center; gap:18px; }}
    .clock-box {{ text-align:right; }}
    .clock-lbl {{ font-size:10px; font-weight:600; text-transform:uppercase;
                  letter-spacing:1.2px; color:var(--t2); }}
    #ist-clock {{ font-family:'Outfit',sans-serif; font-size:20px;
                  font-weight:700; color:var(--blue); }}

    /* ── Mode Badges ─────────────────────────────────────── */
    .mode-strip {{
      display:flex; gap:10px; align-items:center; flex-wrap:wrap;
    }}
    .badge {{
      display:flex; align-items:center; gap:7px;
      padding:8px 14px; border-radius:10px;
      font-size:12px; font-weight:700; text-transform:uppercase;
      letter-spacing:0.8px;
    }}
    .pulse-dot {{
      width:9px; height:9px; border-radius:50%;
      animation:pulse 1.8s infinite ease-in-out;
    }}
    @keyframes pulse {{
      0%   {{ box-shadow:0 0 0 0 {pulse_color}; }}
      70%  {{ box-shadow:0 0 0 9px rgba(0,0,0,0); }}
      100% {{ box-shadow:0 0 0 0 rgba(0,0,0,0); }}
    }}

    /* ── Panels ──────────────────────────────────────────── */
    .panel {{
      background:var(--panel); backdrop-filter:blur(14px);
      border:1px solid var(--border); border-radius:22px;
      padding:24px 28px;
      box-shadow:0 12px 36px -12px rgba(0,0,0,0.45);
    }}
    .panel-title {{
      font-family:'Outfit',sans-serif; font-size:17px; font-weight:600;
      margin-bottom:18px; color:var(--t1);
      display:flex; align-items:center; justify-content:space-between;
    }}

    /* ── Main grid ───────────────────────────────────────── */
    .main-grid {{
      display:grid;
      grid-template-columns:1.6fr 1fr;
      gap:20px;
    }}
    .left-col  {{ display:flex; flex-direction:column; gap:20px; }}
    .right-col {{ display:flex; flex-direction:column; gap:20px; }}

    /* ── Status row ──────────────────────────────────────── */
    .status-row {{
      display:flex; gap:0; border-radius:18px; overflow:hidden;
      border:1px solid var(--border);
    }}
    .stat-cell {{
      flex:1; padding:16px 18px;
      border-right:1px solid var(--border);
      background:var(--panel); backdrop-filter:blur(12px);
    }}
    .stat-cell:last-child {{ border-right:none; }}
    .stat-lbl {{ font-size:10px; font-weight:600; text-transform:uppercase;
                 letter-spacing:1.2px; color:var(--t2); margin-bottom:5px; }}
    .stat-val {{ font-family:'Outfit',sans-serif; font-size:22px;
                 font-weight:700; }}

    /* ── Score bars ──────────────────────────────────────── */
    .score-grid {{
      display:grid; grid-template-columns:repeat(6,1fr); gap:10px;
    }}
    .score-bar-wrap {{
      display:flex; flex-direction:column; align-items:center; gap:6px;
    }}
    .score-bar-outer {{
      width:100%; height:6px; background:rgba(255,255,255,0.06);
      border-radius:3px; overflow:hidden;
    }}
    .score-bar-inner {{
      height:100%; border-radius:3px;
      transition:width 0.4s ease, background-color 0.4s ease;
    }}
    .score-lbl {{ font-size:10px; color:var(--t2); font-weight:600; }}
    .score-num {{ font-family:'Outfit',sans-serif; font-size:18px;
                  font-weight:700; }}
    .net-score-row {{
      display:flex; justify-content:space-between; align-items:center;
      margin-top:16px; padding-top:14px;
      border-top:1px solid var(--border);
    }}

    /* ── Trade cards ─────────────────────────────────────── */
    .trade-card {{
      border-radius:18px; padding:20px;
      border:1px solid var(--border);
      background:rgba(255,255,255,0.018);
      display:flex; flex-direction:column; gap:12px;
      position:relative;
    }}
    .trade-card.buy  {{ border-left:4px solid var(--emerald); }}
    .trade-card.sell {{ border-left:4px solid var(--rose); }}
    .tc-header {{ display:flex; justify-content:space-between; align-items:center; }}
    .tc-title  {{ font-family:'Outfit',sans-serif; font-size:16px; font-weight:700; }}
    .tc-pnl    {{ font-family:'Outfit',sans-serif; font-size:20px; font-weight:800; }}
    .pnl-pos   {{ color:var(--emerald); }}
    .pnl-neg   {{ color:var(--rose); }}
    .tc-grid   {{ display:grid; grid-template-columns:1fr 1fr; gap:6px 14px;
                  font-size:12px; }}
    .tc-row    {{ display:flex; flex-direction:column; gap:2px; }}
    .tc-lbl    {{ font-size:10px; color:var(--t2); text-transform:uppercase;
                  letter-spacing:0.8px; }}
    .tc-dat    {{ font-weight:600; font-size:13px; }}
    .lock-badge {{
      font-size:10px; padding:3px 8px; border-radius:6px;
      background:rgba(245,158,11,0.15); color:var(--amber);
      border:1px solid rgba(245,158,11,0.3); font-weight:600;
    }}

    /* ── Controls panel ──────────────────────────────────── */
    .controls-grid {{ display:flex; flex-direction:column; gap:14px; }}
    .btn-action {{
      padding:13px 20px; border-radius:12px; border:none; cursor:pointer;
      font-family:'Inter',sans-serif; font-size:13px; font-weight:700;
      color:#fff; transition:all 0.2s ease;
      box-shadow:0 4px 12px rgba(0,0,0,0.3); width:100%;
    }}
    .btn-action:hover {{ transform:translateY(-1px); filter:brightness(1.1); }}
    .btn-rt-on  {{ background:linear-gradient(135deg,#0ea5e9,#1d4ed8); }}
    .btn-rt-off {{ background:linear-gradient(135deg,#f43f5e,#b91c1c); }}
    .btn-sell-on  {{ background:linear-gradient(135deg,#10b981,#047857); }}
    .btn-sell-off {{ background:linear-gradient(135deg,#f59e0b,#b45309); }}

    .token-form {{
      display:flex; flex-direction:column; gap:8px; margin-top:4px;
    }}
    .token-form label {{
      font-size:11px; font-weight:600; text-transform:uppercase;
      letter-spacing:0.8px; color:var(--t2);
    }}
    .token-form input {{
      background:rgba(255,255,255,0.05); border:1px solid var(--border);
      border-radius:9px; padding:10px 12px; color:var(--t1);
      font-family:'Inter',sans-serif; font-size:12px;
      outline:none; transition:border-color 0.2s;
    }}
    .token-form input:focus {{ border-color:rgba(14,165,233,0.5); }}
    .btn-save {{
      padding:10px 16px; border-radius:9px; border:none; cursor:pointer;
      background:linear-gradient(135deg,var(--purple),#6d28d9);
      color:#fff; font-size:12px; font-weight:700; margin-top:2px;
      transition:all 0.2s ease;
    }}
    .btn-save:hover {{ filter:brightness(1.12); transform:translateY(-1px); }}

    /* ── Orphan alert ─────────────────────────────────────── */
    .orphan-alert {{
      background:rgba(244,63,94,0.1); border:1px solid rgba(244,63,94,0.4);
      border-radius:14px; padding:16px 20px; color:var(--rose);
      font-size:13px; font-weight:600; display:none;
    }}

    /* ── Order log ───────────────────────────────────────── */
    #order-status {{
      font-size:12px; color:var(--t2); padding:10px 14px;
      background:rgba(255,255,255,0.03); border-radius:9px;
      border:1px solid var(--border); word-break:break-all;
      min-height:36px;
    }}

    /* ── Waiting state ───────────────────────────────────── */
    .waiting-box {{
      text-align:center; padding:50px 20px;
    }}
    .waiting-box .emoji {{ font-size:48px; margin-bottom:14px; }}
    .waiting-box .wt    {{ font-family:'Outfit',sans-serif; font-size:22px;
                           font-weight:700; color:var(--blue); margin-bottom:8px; }}
    .waiting-box .ws    {{ font-size:14px; color:var(--t2); }}

    /* ── Misc helpers ─────────────────────────────────────── */
    .text-bull {{ color:var(--emerald); }}
    .text-bear {{ color:var(--rose); }}
    .text-dim  {{ color:var(--t2); font-size:12px; }}
    .divider   {{ border:none; border-top:1px solid var(--border); margin:6px 0; }}
  </style>
</head>
<body>

  <!-- ── Header ─────────────────────────────────────────── -->
  <header>
    <div class="brand">
      <h1>REAL_SWARM</h1>
      <p>Multi-segment arbitrage &amp; option writing engine · Upstox + Shoonya</p>
    </div>
    <div class="header-right">
      <div class="clock-box">
        <div class="clock-lbl">IST Time</div>
        <div id="ist-clock">--:--:-- IST</div>
      </div>
      <div class="mode-strip">
        <div class="badge" style="background:rgba(255,255,255,0.04);border:1px solid var(--border);">
          <div class="pulse-dot" style="background:{mode_color};box-shadow:0 0 8px {mode_color};"></div>
          <span style="color:{mode_color};">{mode_label}</span>
        </div>
        <div class="badge" style="background:rgba(255,255,255,0.04);border:1px solid var(--border);">
          <span style="color:{sell_color};">{sell_label}</span>
        </div>
        <div class="badge" style="background:rgba(255,255,255,0.04);border:1px solid var(--border);">
          <span style="color:{shoo_color};">{shoo_label}</span>
        </div>
      </div>
    </div>
  </header>

  <!-- ── Status Row ─────────────────────────────────────── -->
  <div class="status-row">
    <div class="stat-cell">
      <div class="stat-lbl">NIFTY LTP</div>
      <div class="stat-val" id="s-ltp">—</div>
    </div>
    <div class="stat-cell">
      <div class="stat-lbl">ATM Strike</div>
      <div class="stat-val" id="s-atm">—</div>
    </div>
    <div class="stat-cell">
      <div class="stat-lbl">Expiry</div>
      <div class="stat-val" id="s-exp" style="font-size:16px;">—</div>
    </div>
    <div class="stat-cell">
      <div class="stat-lbl">Daily Trades</div>
      <div class="stat-val" id="s-trades">0</div>
    </div>
    <div class="stat-cell">
      <div class="stat-lbl">W / L</div>
      <div class="stat-val" id="s-wl">0W / 0L</div>
    </div>
    <div class="stat-cell">
      <div class="stat-lbl">Real PnL</div>
      <div class="stat-val" id="s-pnl">₹0.00</div>
    </div>
  </div>

  <!-- ── Always-Visible 2-Column Layout ──────────── -->
  <div class="main-grid" style="display:grid;">

    <!-- ── LEFT: signals / waiting (toggles based on market state) ── -->
    <div class="left-col">

      <!-- Pre-market / booting waiting box -->
      <div class="waiting-box" id="waiting-box">
        <div class="emoji">⏳</div>
        <div class="wt">Pre-Market Mode</div>
        <div class="ws" id="waiting-msg">Bot initialising…</div>
      </div>

      <!-- Active signals (hidden until market is live) -->
      <div id="active-signals" style="display:none;display:flex;flex-direction:column;gap:20px;">

        <!-- Group Scores -->
        <div class="panel">
          <div class="panel-title">
            Swarm Group Scores
            <span id="ws-badge" class="text-dim">● WS</span>
          </div>
          <div class="score-grid" id="score-grid">
            <!-- Populated by JS -->
          </div>
          <div class="net-score-row">
            <div>
              <div class="stat-lbl">Net Score</div>
              <div id="net-score" class="stat-val" style="font-size:28px;">—</div>
            </div>
            <div style="text-align:right;">
              <div class="stat-lbl">Direction</div>
              <div id="direction" class="stat-val" style="font-size:20px;">—</div>
            </div>
          </div>
        </div>

        <!-- Active BUY Trade -->
        <div id="buy-panel" style="display:none;">
          <div class="trade-card buy" id="buy-card">
            <!-- Populated by JS -->
          </div>
        </div>

        <!-- Active SELL Trade -->
        <div id="sell-panel" style="display:none;">
          <div class="trade-card sell" id="sell-card">
            <!-- Populated by JS -->
          </div>
        </div>

        <!-- No trades placeholder -->
        <div id="no-trades" class="panel" style="text-align:center;padding:30px;">
          <div style="font-size:32px;margin-bottom:10px;">🔍</div>
          <div style="color:var(--t2);font-size:13px;">No active positions. Monitoring signals…</div>
        </div>

        <!-- Orphan alert -->
        <div class="orphan-alert" id="orphan-alert">
          ⚠ MANUAL EXIT REQUIRED — Orphan positions detected. Check broker terminal.
          <div id="orphan-list" style="margin-top:8px;font-size:11px;font-weight:400;"></div>
        </div>

      </div><!-- /active-signals -->
    </div><!-- /left-col -->

    <!-- ── RIGHT: controls — ALWAYS VISIBLE ── -->
    <div class="right-col">

      <!-- Controls -->
      <div class="panel">
        <div class="panel-title">Controls</div>
        <div class="controls-grid">
          <form method="post" action="/toggle_trading">
            <button type="submit" class="btn-action {'btn-rt-off' if rt_on else 'btn-rt-on'}">
              {'⏹ Switch to Paper Trading' if rt_on else '▶ Go Live (Real Trading)'}
            </button>
          </form>
          <form method="post" action="/toggle_selling">
            <button type="submit" class="btn-action {'btn-sell-off' if sell_on else 'btn-sell-on'}">
              {'⏸ Disable Option Selling' if sell_on else '▶ Enable Option Selling'}
            </button>
          </form>
        </div>
      </div>

      <!-- Shoonya SuperToken -->
      <div class="panel">
        <div class="panel-title">Shoonya Session
          <span style="font-size:11px;font-weight:400;color:{'#10b981' if bot_config.SHOONYA_CONNECTED else '#9ca3af'}">
            {'✓ Auto-connected' if bot_config.SHOONYA_CONNECTED else '⚙ Auto-login runs at boot'}
          </span>
        </div>
        <p style="font-size:12px;color:#6b7280;margin-bottom:12px;">
          Login is automated via cred.yml (Selenium). Paste a token below only if auto-login fails.
        </p>
        <form method="post" action="/save_supertoken" class="token-form">
          <label>SuperToken (manual override — leave blank if auto-login worked)</label>
          <input type="password" name="supertoken"
                 placeholder="Paste today’s supertoken…"
                 autocomplete="off">
          <button type="submit" class="btn-save">💾 Save &amp; Connect</button>
        </form>
      </div>

      <!-- Order Status -->
      <div class="panel">
        <div class="panel-title">Last Order Status</div>
        <div id="order-status">Waiting for first order…</div>
      </div>

      <!-- Theta Engine Status -->
      <div class="panel" id="theta-panel" style="display:none;">
        <div class="panel-title">Theta Option Selling (Mon/Tue)</div>
        <div style="display:flex;flex-direction:column;gap:10px;">
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">ATM at Entry</span>
            <span id="t-atm" style="font-weight:600;">—</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">CE Strike / Entry</span>
            <span id="t-ce-info" style="font-weight:600;">—</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">PE Strike / Entry</span>
            <span id="t-pe-info" style="font-weight:600;">—</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">CE LTP / SL</span>
            <span id="t-ce-ltp" style="font-weight:600;color:var(--rose);">—</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">PE LTP / SL</span>
            <span id="t-pe-ltp" style="font-weight:600;color:var(--rose);">—</span>
          </div>
          <hr class="divider">
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">CE PnL</span>
            <span id="t-ce-pnl" style="font-weight:600;">₹0.00</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">PE PnL</span>
            <span id="t-pe-pnl" style="font-weight:600;">₹0.00</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:14px;border-top:1px solid var(--border);padding-top:8px;">
            <span style="font-weight:700;">Total Theta PnL</span>
            <span id="t-total-pnl" style="font-weight:700;color:var(--emerald);">₹0.00</span>
          </div>
          <div style="font-size:10px;color:var(--purple);margin-top:6px;line-height:1.4;" id="t-orders"></div>
        </div>
      </div>

      <!-- Session Stats -->
      <div class="panel">
        <div class="panel-title">Session Stats (Real Trades)</div>
        <div style="display:flex;flex-direction:column;gap:10px;">
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">Real Trades</span>
            <span id="r-trades" style="font-weight:600;">0</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">Win Rate</span>
            <span id="r-wr" style="font-weight:600;">—</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:13px;">
            <span class="text-dim">Real PnL</span>
            <span id="r-pnl" style="font-weight:600;">₹0.00</span>
          </div>
          <hr class="divider">
          <div style="display:flex;justify-content:space-between;font-size:12px;">
            <span class="text-dim">WS Cache</span>
            <span id="r-wsc" style="font-weight:500;">—</span>
          </div>
          <div style="display:flex;justify-content:space-between;font-size:12px;">
            <span class="text-dim">Bot Thread</span>
            <span id="r-bt" style="font-weight:500;">—</span>
          </div>
        </div>
      </div>

    </div><!-- /right-col -->
  </div><!-- /main-grid -->

<script>
  // ── IST Clock ────────────────────────────────────────────────────────────────
  function updateClock() {{
    const now = new Date();
    const ist = new Date(now.getTime() + 5.5 * 3600000);
    document.getElementById('ist-clock').innerText =
      ist.toISOString().substr(11, 8) + ' IST';
  }}
  setInterval(updateClock, 1000);
  updateClock();

  // ── Score Bar Renderer ───────────────────────────────────────────────────────
  function renderScoreGrid(scores, net) {{
    const grid = document.getElementById('score-grid');
    if (!scores || Object.keys(scores).length === 0) {{
      grid.innerHTML = '<div class="text-dim" style="grid-column:1/-1;text-align:center;padding:20px;">Waiting for first signal…</div>';
      return;
    }}
    let html = '';
    for (const [g, v] of Object.entries(scores)) {{
      const isPos  = v >= 0;
      const color  = isPos ? '#10b981' : '#f43f5e';
      const pct    = Math.min(100, Math.abs(v) * 8);  // scale 0-100
      const numCls = isPos ? 'text-bull' : 'text-bear';
      html += `
        <div class="score-bar-wrap">
          <div class="score-lbl">${{g}}</div>
          <div class="score-bar-outer">
            <div class="score-bar-inner" style="width:${{pct}}%;background:${{color}};"></div>
          </div>
          <div class="score-num ${{numCls}}">${{v >= 0 ? '+' : ''}}${{v}}</div>
        </div>`;
    }}
    grid.innerHTML = html;

    const netEl = document.getElementById('net-score');
    const dirEl = document.getElementById('direction');
    netEl.innerText = (net >= 0 ? '+' : '') + net;
    netEl.style.color = net >= 0 ? '#10b981' : '#f43f5e';
    dirEl.innerText   = net > 0 ? 'BULL ▲' : net < 0 ? 'BEAR ▼' : 'FLAT —';
    dirEl.style.color = net > 0 ? '#10b981' : net < 0 ? '#f43f5e' : '#9ca3af';
  }}

  // ── Trade Card Renderer ──────────────────────────────────────────────────────
  function renderTradeCard(cardId, panelId, trade, type) {{
    const panel = document.getElementById(panelId);
    const card  = document.getElementById(cardId);
    if (!trade) {{
      panel.style.display = 'none';
      return;
    }}
    panel.style.display = 'block';
    const pnlCls  = trade.pnl_rs >= 0 ? 'pnl-pos' : 'pnl-neg';
    const pnlSign = trade.pnl_rs >= 0 ? '+' : '';
    const lockHtml = (type === 'sell' && trade.locked)
      ? `<span class="lock-badge">🔒 LOCK ${{Math.floor(trade.lock_remaining_s/60)}}m${{trade.lock_remaining_s%60}}s</span>`
      : '';
    const tslVal  = trade.active_sl
      ? `${{trade.active_sl.toFixed(2)}}${{trade.is_trailing ? ' (Trail)' : ' (Initial)'}}`
      : '—';
    const realOrd = trade.real_order_id
      ? `<div style="font-size:10px;color:var(--purple);margin-top:6px;">📋 Order: ${{trade.real_order_id}}</div>`
      : '';

    const tradeMode = trade.real_order_id ? 'Real' : 'Papertrade';

    card.innerHTML = `
      <div class="tc-header">
        <div>
          <div class="tc-title">
            ${{type === 'buy' ? '📈 BUY' : '📉 SELL'}} ${{trade.option_type}} ${{trade.strike}} (${{tradeMode}})
            ${{lockHtml}}
          </div>
          <div class="text-dim" style="margin-top:4px;">${{trade.direction}} · ${{trade.hold_mins}}m held</div>
        </div>
        <div class="tc-pnl ${{pnlCls}}">${{pnlSign}}₹${{trade.pnl_rs.toFixed(2)}}</div>
      </div>
      <div class="tc-grid">
        <div class="tc-row"><div class="tc-lbl">Entry</div><div class="tc-dat">₹${{trade.entry_price.toFixed(2)}}</div></div>
        <div class="tc-row"><div class="tc-lbl">Current LTP</div><div class="tc-dat">₹${{trade.current_price.toFixed(2)}}</div></div>
        <div class="tc-row"><div class="tc-lbl">Trail SL</div><div class="tc-dat" style="color:var(--rose);">₹${{tslVal}}</div></div>
        <div class="tc-row">
          <div class="tc-lbl">${{type === 'sell' ? 'Trough' : 'Peak'}}</div>
          <div class="tc-dat">₹${{(type === 'sell' ? trade.trough : trade.peak || trade.entry_price).toFixed(2)}}</div>
        </div>
      </div>
      <div style="font-size:11px;color:var(--t2);border-top:1px solid var(--border);padding-top:8px;line-height:1.5;">
        ${{trade.entry_reason || ''}}
      </div>
      ${{realOrd}}`;
  }}

  // ── Dashboard Poller ─────────────────────────────────────────────────────────
  async function updateDashboard() {{
    try {{
      const r    = await fetch('/api/status');
      const data = await r.json();

      // Pre-market / starting
      if (data.status === 'starting' || data.status === 'waiting') {{
        document.getElementById('waiting-box').style.display  = 'block';
        document.getElementById('active-signals').style.display = 'none';
        document.getElementById('waiting-msg').innerText =
          data.message || 'Initialising…';
        return;
      }}

      document.getElementById('waiting-box').style.display   = 'none';
      document.getElementById('active-signals').style.display = 'flex';

      // Status row
      document.getElementById('s-ltp').innerText    = data.index_ltp ? data.index_ltp.toFixed(2) : '—';
      document.getElementById('s-atm').innerText    = data.atm_strike || '—';
      document.getElementById('s-exp').innerText    = data.options_expiry || '—';
      document.getElementById('s-trades').innerText = data.daily_trades || 0;

      const wlEl = document.getElementById('s-wl');
      wlEl.innerText = `${{data.session_wins}}W / ${{data.session_losses}}L`;
      wlEl.style.color = data.session_wins >= data.session_losses ? '#10b981' : '#f43f5e';

      const pnlEl = document.getElementById('s-pnl');
      pnlEl.innerText   = `${{data.session_pnl_rs >= 0 ? '+' : ''}}₹${{data.session_pnl_rs.toFixed(2)}}`;
      pnlEl.style.color = data.session_pnl_rs >= 0 ? '#10b981' : '#f43f5e';

      // WS badge
      const wsBadge = document.getElementById('ws-badge');
      wsBadge.innerText = `● WS ${{data.ws_cache_size || 0}} instr`;
      wsBadge.style.color = data.ws_connected ? '#10b981' : '#f43f5e';

      // Group scores
      renderScoreGrid(data.group_scores, data.last_net_score);

      // Trade cards
      renderTradeCard('buy-card',  'buy-panel',  data.active_buy,  'buy');
      renderTradeCard('sell-card', 'sell-panel', data.active_sell, 'sell');

      // No-trades placeholder
      const hasAny = data.active_buy || data.active_sell;
      document.getElementById('no-trades').style.display = hasAny ? 'none' : 'block';

      // Update Theta Engine Status card
      const tPanel = document.getElementById('theta-panel');
      if (data.theta_engine_active && data.theta_data) {{
        tPanel.style.display = 'block';
        const td = data.theta_data;
        
        document.getElementById('t-atm').innerText = td.ce_strike ? (td.ce_strike - 250) : '—';
        document.getElementById('t-ce-info').innerText = td.ce_strike ? `${{td.ce_strike}} CE @ ₹${{td.ce_entry.toFixed(2)}}` : '—';
        document.getElementById('t-pe-info').innerText = td.pe_strike ? `${{td.pe_strike}} PE @ ₹${{td.pe_entry.toFixed(2)}}` : '—';
        
        const ceLtpVal = td.ce_current ? `₹${{td.ce_current.toFixed(2)}} / ₹${{td.ce_sl.toFixed(2)}}` : '—';
        const peLtpVal = td.pe_current ? `₹${{td.pe_current.toFixed(2)}} / ₹${{td.pe_sl.toFixed(2)}}` : '—';
        document.getElementById('t-ce-ltp').innerText = ceLtpVal;
        document.getElementById('t-pe-ltp').innerText = peLtpVal;
        
        const cePnlEl = document.getElementById('t-ce-pnl');
        if (td.ce_pnl !== null) {{
          cePnlEl.innerText = `${{td.ce_pnl >= 0 ? '+' : ''}}₹${{td.ce_pnl.toFixed(2)}}`;
          cePnlEl.style.color = td.ce_pnl >= 0 ? '#10b981' : '#f43f5e';
        }} else {{
          cePnlEl.innerText = td.ce_open ? 'Monitoring' : 'Closed';
          cePnlEl.style.color = '#9ca3af';
        }}
        
        const pePnlEl = document.getElementById('t-pe-pnl');
        if (td.pe_pnl !== null) {{
          pePnlEl.innerText = `${{td.pe_pnl >= 0 ? '+' : ''}}₹${{td.pe_pnl.toFixed(2)}}`;
          pePnlEl.style.color = td.pe_pnl >= 0 ? '#10b981' : '#f43f5e';
        }} else {{
          pePnlEl.innerText = td.pe_open ? 'Monitoring' : 'Closed';
          pePnlEl.style.color = '#9ca3af';
        }}
        
        const totalPnlEl = document.getElementById('t-total-pnl');
        if (td.total_pnl !== null) {{
          totalPnlEl.innerText = `${{td.total_pnl >= 0 ? '+' : ''}}₹${{td.total_pnl.toFixed(2)}}`;
          totalPnlEl.style.color = td.total_pnl >= 0 ? '#10b981' : '#f43f5e';
        }} else {{
          totalPnlEl.innerText = '₹0.00';
          totalPnlEl.style.color = '#9ca3af';
        }}
        
        let ordersHtml = '';
        if (td.ce_order_id) ordersHtml += `CE: ${{td.ce_order_id}}<br>`;
        if (td.pe_order_id) ordersHtml += `PE: ${{td.pe_order_id}}`;
        document.getElementById('t-orders').innerHTML = ordersHtml ? `📋 Orders:<br>${{ordersHtml}}` : '';
      }} else {{
        tPanel.style.display = 'none';
      }}

      // Order status
      const osEl = document.getElementById('order-status');
      if (data.last_order_status) {{
        osEl.innerText   = data.last_order_status;
        osEl.style.color = data.last_order_status.includes('FILLED') ? '#10b981'
                         : data.last_order_status.includes('REJECT')  ? '#f43f5e'
                         : data.last_order_status.includes('ORPHAN')  ? '#f43f5e'
                         : '#9ca3af';
      }}

      // Orphan alert
      const oAlert = document.getElementById('orphan-alert');
      const oList  = document.getElementById('orphan-list');
      if (data.orphan_positions && data.orphan_positions.length > 0) {{
        oAlert.style.display = 'block';
        oList.innerHTML = data.orphan_positions.map(
          o => `${{o.time}} · ${{o.side}} ${{o.symbol}}`
        ).join('<br>');
      }} else {{
        oAlert.style.display = 'none';
      }}

      // Sidebar stats
      const rt = data.session_wins + data.session_losses;
      document.getElementById('r-trades').innerText = rt;
      const wrPct = rt > 0 ? ((data.session_wins / rt) * 100).toFixed(1) + '%' : '—';
      document.getElementById('r-wr').innerText = wrPct;
      const rpEl = document.getElementById('r-pnl');
      rpEl.innerText   = `${{data.session_pnl_rs >= 0 ? '+' : ''}}₹${{data.session_pnl_rs.toFixed(2)}}`;
      rpEl.style.color = data.session_pnl_rs >= 0 ? '#10b981' : '#f43f5e';
      document.getElementById('r-wsc').innerText = `${{data.ws_cache_size || 0}} / 74`;
      const btEl = document.getElementById('r-bt');
      btEl.innerText   = data.bot_thread_alive ? 'Running ✓' : 'DEAD ✗';
      btEl.style.color = data.bot_thread_alive ? '#10b981' : '#f43f5e';

    }} catch (e) {{
      console.error('Poll error:', e);
    }}
  }}

  setInterval(updateDashboard, 2000);
  updateDashboard();
</script>
</body>
</html>"""

    return web.Response(text=html, content_type="text/html")


# ── Web server ────────────────────────────────────────────────────────────────

async def start_web_server() -> None:
    """Build aiohttp app and start server on port 7860."""
    app = web.Application()
    app.router.add_get("/",                dashboard)
    app.router.add_get("/health",          health_check)
    app.router.add_get("/api/status",      api_status)
    app.router.add_post("/toggle_trading", toggle_trading)
    app.router.add_post("/toggle_selling", toggle_selling)
    app.router.add_post("/save_supertoken",save_supertoken)

    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", 7860)
    await site.start()
    logger.info("✓ Dashboard running → http://0.0.0.0:7860")

    # Bot thread watchdog: log alert if thread dies
    while True:
        await asyncio.sleep(30)
        if _bot_thread and not _bot_thread.is_alive():
            logger.critical(
                "⚠ Bot thread is DEAD. Dashboard still serving. "
                "Restart app.py to restore trading."
            )


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    # Kill anything occupying port 7860 first
    kill_port_holder(7860)

    # Configure logging once
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    logging.getLogger("websockets").setLevel(logging.WARNING)
    logging.getLogger("aiohttp.access").setLevel(logging.WARNING)

    # Start SwarmController + RealTrader in background daemon thread
    _bot_thread = threading.Thread(
        target=run_swarm_in_background,
        name="SwarmBotThread",
        daemon=True,
    )
    _bot_thread.start()
    logger.info("SwarmBotThread started (daemon).")

    # Give it a moment so swarm_instance is assigned before first /api/status
    time.sleep(0.5)

    # Start aiohttp server on main thread — blocks until Ctrl+C
    try:
        asyncio.run(start_web_server())
    except KeyboardInterrupt:
        logger.info("Dashboard stopped by user (Ctrl+C).")
