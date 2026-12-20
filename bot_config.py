# ── Execution Toggles ─────────────────────────────────────────────────────────

# True  → realtrade.py places real Shoonya orders for BUY entries
# False → paper-only, Shoonya is never called (safe default)
REAL_TRADING_ENABLED: bool = False

# True  → realtrade.py also places real SELL (option writing) orders
# False → SELL signals go to paper DB only; no real SELL order to Shoonya
# Has zero effect when REAL_TRADING_ENABLED is False.
OPTION_SELLING_ENABLED: bool = True

# ── Shoonya Session State ─────────────────────────────────────────────────────

# Paste today's supertoken via dashboard → realtrade.login() is hot-reloaded
SHOONYA_SUPERTOKEN: str = ""
SHOONYA_USER_ID: str = ""       # e.g. "FB2092"
SHOONYA_ACCOUNT_ID: str = ""    # e.g. "FB2092"

# Set True by realtrade._heartbeat() after successful api.get_order_book() ping
SHOONYA_CONNECTED: bool = False

# ── Session Statistics (real trades only — paper stats live in PostgreSQL) ────

SESSION_REAL_TRADES: int = 0
SESSION_WINS: int = 0
SESSION_LOSSES: int = 0
SESSION_PNL_RS: float = 0.0     # Running ₹ PnL from real Shoonya fills

# ── Last Order Tracking ───────────────────────────────────────────────────────

LAST_BUY_ORDER_ID: str = ""         # Shoonya norenordno for active/last BUY
LAST_SELL_ORDER_ID: str = ""        # Shoonya norenordno for active/last SELL
LAST_BUY_FILL_PRICE: float = 0.0    # Actual fill price from Shoonya for BUY entry
LAST_SELL_FILL_PRICE: float = 0.0   # Actual fill price from Shoonya for SELL entry
LAST_ORDER_STATUS: str = ""         # Human-readable last order result for dashboard

# ── Live Swarm Score Mirror (updated by app.py api_status on each active trade) ─
# Group scores from the CURRENT active trade's entry verdict (best available
# without modifying main_swarm.py — updated on entry, cleared on exit)
LAST_NET_SCORE: int = 0
LAST_G_SCORES: dict = {}            # {"G1":0, "G2":0, "G3":0, "G4":0, "G5":0, "G6":0}
LAST_DIRECTION: str = "NONE"        # "BULL", "BEAR", or "NONE"

# ── Orphan Position Registry ──────────────────────────────────────────────────
# Populated when an exit order fails all retries. Dashboard shows RED alert.
# Format: [{"symbol":"NIFTY26JUN25C24050", "side":"B"/"S", "time":"HH:MM:SS"}]
ORPHAN_POSITIONS: list = []

# ── WebSocket Error Throttle Filter ───────────────────────────────────────────
import logging

class ThrottledWebsocketFilter(logging.Filter):
    def __init__(self):
        super().__init__()
        self.error_count = 0

    def filter(self, record):
        msg = record.getMessage()
        if "Connection to remote host was lost" in msg or "goodbye" in msg:
            self.error_count += 1
            if self.error_count > 3:
                return False
        return True

WS_FILTER = ThrottledWebsocketFilter()
logging.getLogger("websocket").addFilter(WS_FILTER)
