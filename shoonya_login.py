import os
import sys
import logging
from api_helper import NorenApiPy

logger = logging.getLogger("SWARM.ShoonyaLogin")

def get_supertoken_from_web() -> bool:
    """
    Auto-refresh Shoonya session token by calling NorenApiPy's automated 
    OAuth performance log extraction login flow.
    """
    try:
        logger.info("Initializing automated Shoonya login & refresh sequence...")
        api = NorenApiPy()
        # check_and_refresh_token checks if token is valid; if not, refreshes it.
        # We can force refresh or let it validate. Let's let it run check_and_refresh_token.
        api.check_and_refresh_token()
        return True
    except Exception as e:
        logger.exception("Shoonya automated login flow failed: %s", e)
        return False

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    get_supertoken_from_web()
