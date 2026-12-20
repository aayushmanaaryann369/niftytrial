import os
import sys
import yaml
import pyotp
import time
import requests
import hashlib
import json
import re
import concurrent.futures
from dotenv import load_dotenv
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from urllib.parse import urlparse, parse_qs

# Load .env file
load_dotenv()

def get_proxy_url():
    my_socks_ip = os.getenv("MY_STATIC_PROXY_IP")
    my_socks_user = os.getenv("PROXY_USER")
    my_socks_pass = os.getenv("PROXY_PASS")

    if my_socks_ip:
        if ":" not in my_socks_ip:
            my_socks_ip = f"{my_socks_ip}:1080"
        if my_socks_user and my_socks_pass:
            return f"socks5h://{my_socks_user}:{my_socks_pass}@{my_socks_ip}"
        else:
            return f"socks5h://{my_socks_ip}"
    
    # Fallback to HTTP_PROXY, but only if set in environment (otherwise return None for direct connection)
    return os.getenv("HTTP_PROXY")

# Set proxy environment variables correctly
PROXY_URL = get_proxy_url()
if PROXY_URL:
    os.environ["HTTP_PROXY"] = PROXY_URL
    os.environ["HTTPS_PROXY"] = PROXY_URL
else:
    os.environ.pop("HTTP_PROXY", None)
    os.environ.pop("HTTPS_PROXY", None)

os.environ["NO_PROXY"] = "localhost,127.0.0.1,::1"

# Monkeypatch requests.post to ensure all Shoonya REST requests route through proxy
# even if start_websocket() or other code strips the HTTP_PROXY/HTTPS_PROXY environment variables.
_original_post = requests.post
def proxied_post(url, *args, **kwargs):
    p_url = get_proxy_url()
    if p_url and 'proxies' not in kwargs:
        kwargs['proxies'] = {
            'http': p_url,
            'https': p_url
        }
    return _original_post(url, *args, **kwargs)
requests.post = proxied_post



from NorenRestApiPy.NorenApi import NorenApi

class Order:
    def __init__(self, buy_or_sell: str = None, product_type: str = None,
                 exchange: str = None, tradingsymbol: str = None, 
                 price_type: str = None, quantity: int = None, 
                 price: float = None, trigger_price: float = None, discloseqty: int = 0,
                 retention: str = 'DAY', remarks: str = "tag"):
        self.buy_or_sell = buy_or_sell
        self.product_type = product_type
        self.exchange = exchange
        self.tradingsymbol = tradingsymbol
        self.quantity = quantity
        self.discloseqty = discloseqty
        self.price_type = price_type
        self.price = price
        self.trigger_price = trigger_price
        self.retention = retention
        self.remarks = remarks
        self.order_id = None

def create_proxy_auth_extension(proxy_host, proxy_port, proxy_username, proxy_password, scheme='http', plugin_path='proxy_auth_plugin.zip'):
    import zipfile
    manifest_json = """
    {
        "version": "1.0.0",
        "manifest_version": 2,
        "name": "Chrome Proxy",
        "permissions": [
            "proxy",
            "tabs",
            "unlimitedStorage",
            "storage",
            "<all_urls>",
            "webRequest",
            "webRequestBlocking"
        ],
        "background": {
            "scripts": ["background.js"]
        },
        "minimum_chrome_version":"22.0.0"
    }
    """

    background_js = f"""
    var config = {{
            mode: "fixed_servers",
            rules: {{
              singleProxy: {{
                scheme: "{scheme}",
                host: "{proxy_host}",
                port: parseInt({proxy_port})
              }},
              bypassList: ["localhost", "127.0.0.1", "[::1]"]
            }}
          }};

    chrome.proxy.settings.set({{value: config, scope: "regular"}}, function({{}});

    chrome.webRequest.onAuthRequired.addListener(
            function(details) {{
                return {{
                    authCredentials: {{
                        username: "{proxy_username}",
                        password: "{proxy_password}"
                    }}
                }};
            }},
            {{urls: ["<all_urls>"]}},
            ["blocking"]
    );
    """

    with zipfile.ZipFile(plugin_path, 'w') as zp:
        zp.writestr("manifest.json", manifest_json)
        zp.writestr("background.js", background_js)
    return plugin_path

class NorenApiPy(NorenApi):
    def __init__(self):
        super().__init__(host='https://api.shoonya.com/NorenWClientAPI/', websocket='wss://api.shoonya.com/NorenWSAPI/')

    def injectOAuthHeader(self, access_token, UID, AID):
        super().injectOAuthHeader(access_token, UID, AID)
        self._NorenApi__access_token = access_token

    def start_websocket(self, subscribe_callback=None, order_update_callback=None,
                        socket_open_callback=None, socket_close_callback=None,
                        socket_error_callback=None):
        # FIX: websocket-client reads HTTP_PROXY/HTTPS_PROXY and attempts HTTP CONNECT
        # tunneling through our SOCKS5 Dante proxy — which rejects it immediately
        # ("Connection to remote host was lost. - goodbye"). Shoonya WS is directly
        # reachable from India without proxy, so we strip the env vars for WS only.
        for _key in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
            os.environ.pop(_key, None)
        super().start_websocket(
            subscribe_callback=subscribe_callback,
            order_update_callback=order_update_callback,
            socket_open_callback=socket_open_callback,
            socket_close_callback=socket_close_callback,
            socket_error_callback=socket_error_callback,
        )
        
    def check_and_refresh_token(self, cred_path='cred.yml'):
        """
        Validates the current session token. If missing or expired,
        automatically performs the headless Selenium login flow to refresh it.
        """
        # Load credentials
        with open(cred_path, 'r') as f:
            cred = yaml.safe_load(f) or {}

        access_token = cred.get('Access_token')
        uid = cred.get('UID') or cred.get('userid')
        account_id = cred.get('Account_ID') or uid

        session_valid = False
        if access_token:
            # Try to validate token by calling get_limits
            self.injectOAuthHeader(access_token, uid, account_id)
            try:
                res = self.get_limits()
                if res and isinstance(res, dict) and res.get('stat') == 'Ok':
                    session_valid = True
                    print("[OK] Loaded existing valid session from cred.yml")
            except Exception:
                pass

        if not session_valid:
            print("[WARN] Session key is invalid or expired. Refreshing token via automated login...")
            new_token = self._run_headless_oauth_login(cred_path)
            if new_token:
                # Reload updated credentials
                with open(cred_path, 'r') as f:
                    cred = yaml.safe_load(f) or {}
                access_token = cred.get('Access_token')
                uid = cred.get('UID') or cred.get('userid')
                account_id = cred.get('Account_ID') or uid
                self.injectOAuthHeader(access_token, uid, account_id)
                print("[OK] Successfully re-authenticated with fresh token!")
            else:
                raise Exception("Failed to automatically authenticate and refresh Shoonya session token.")

    def _run_headless_oauth_login(self, cred_path):
        with open(cred_path, 'r') as f:
            cred = yaml.safe_load(f) or {}

        CLIENT_ID   = str(cred['client_id']).strip()
        USER_ID     = str(cred.get('UID') or cred.get('userid')).strip()
        PASSWORD    = str(cred['password']).strip()
        TOTP_SECRET = str(cred['twoFA']).strip()
        SECRET_CODE = str(cred.get('Secret_Code') or cred.get('api_secret')).strip()
        LOGIN_URL   = f'https://api.shoonya.com/OAuthlogin/investor-entry-level/login?api_key={CLIENT_ID}&route_to={USER_ID}'
        TOKEN_URL   = "https://api.shoonya.com/NorenWClientAPI/GenAcsTok"

        # Headless Chrome/Chromium options
        # NOTE: --remote-debugging-pipe removed — crashes Chromium (Debian package), only valid for full Chrome.
        # NOTE: Extensions removed — incompatible with --headless=new in Chromium.
        options = webdriver.ChromeOptions()
        
        # Explicitly set Chromium binary for Debian/HF Space containers
        # (Debian package installs as 'chromium', not 'google-chrome')
        chromium_bin = os.environ.get('CHROME_BIN', '')
        if not chromium_bin:
            import shutil
            chromium_bin = shutil.which('chromium') or shutil.which('chromium-browser') or ''
        if chromium_bin:
            options.binary_location = chromium_bin
            
        options.add_argument('--headless=new')
        options.add_argument('--no-sandbox')
        options.add_argument('--disable-dev-shm-usage')
        options.add_argument('--disable-gpu')
        options.add_argument('--disable-extensions')
        # NOTE: goog:loggingPrefs/'performance' is NOT supported in --headless=new Chromium.
        # We use current_url polling + page source as primary auth_code capture strategies.
        # Only attempt performance logging as a last-resort legacy fallback.
        try:
            options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})
        except Exception:
            pass

        # Linux-specific binary and driver paths (for Docker/HF Space execution)
        import platform
        chrome_service = None
        if platform.system() == "Linux":
            driver_path = '/usr/bin/chromedriver'
            if os.path.exists(driver_path):
                from selenium.webdriver.chrome.service import Service
                chrome_service = Service(executable_path=driver_path)

        old_http = os.environ.pop("HTTP_PROXY", None)
        old_https = os.environ.pop("HTTPS_PROXY", None)

        proxy_val = get_proxy_url()

        # Initialize driver to None so the outer finally block doesn't NameError
        # if webdriver.Chrome() itself raises (e.g., chromium not found).
        driver = None
        try:
            # We do NOT route Selenium browser traffic through the SOCKS5 proxy.
            # 1. The Shoonya OAuth login page is public and does not restrict access by IP.
            # 2. Chrome/Chromium does not natively support SOCKS5 username/password auth via CLI args.
            # 3. Only the token exchange (requests.post) and API REST calls must run via proxy, which is handled separately.
            if proxy_val:
                print("[INFO] Skipping browser proxy; only REST API calls will use the proxy.")
            
            if chrome_service:
                driver = webdriver.Chrome(service=chrome_service, options=options)
            else:
                driver = webdriver.Chrome(options=options)
        finally:
            if old_http:
                os.environ["HTTP_PROXY"] = old_http
            if old_https:
                os.environ["HTTPS_PROXY"] = old_https

        if driver is None:
            print("[ERROR] Failed to launch Chrome/Chromium driver. Cannot perform headless OAuth login.")
            return None
        wait   = WebDriverWait(driver, 30)
        auth_code = None
        captured_logs = []

        def _extract_code_from_url(url_str):
            """Extract OAuth auth code from any URL string containing 'code='."""
            if not url_str or 'code=' not in url_str:
                return None
            match = re.search(r'[?&#]code=([^&/#]+)', url_str)
            return match.group(1) if match else None

        def dump_perf_logs(drv):
            """Legacy: capture Chrome performance logs (works with old headless / full Chrome only)."""
            try:
                logs = drv.get_log('performance')
                for entry in logs:
                    captured_logs.append(entry)
            except Exception:
                pass

        try:
            driver.get(LOGIN_URL)
            wait.until(EC.element_to_be_clickable((By.CSS_SELECTOR, "input[type='password']")))
            time.sleep(1)
            
            all_inputs = driver.find_elements(By.CSS_SELECTOR, "input:not([type='hidden']):not([type='checkbox']):not([type='radio'])")
            visible_inputs = [inp for inp in all_inputs if inp.is_displayed()]
            
            if len(visible_inputs) < 3:
                print("[WARN] Login page did not render expected input fields (got %d). Aborting." % len(visible_inputs))
                return None
                
            # Input credentials
            visible_inputs[0].click()
            visible_inputs[0].clear()
            visible_inputs[0].send_keys(USER_ID)
            
            visible_inputs[1].click()
            visible_inputs[1].clear()
            visible_inputs[1].send_keys(PASSWORD)
            
            otp_value = pyotp.TOTP(TOTP_SECRET).now()
            visible_inputs[2].click()
            visible_inputs[2].clear()
            visible_inputs[2].send_keys(otp_value)
            
            # Submit login
            wait.until(EC.element_to_be_clickable((By.XPATH, "//button[normalize-space()='LOGIN']"))).click()
            
            # ── Strategy 1 (PRIMARY): Poll driver.current_url ──────────────────
            # This is the most reliable method and works with ALL headless modes
            # including --headless=new Chromium where performance logging is broken.
            # After a successful login, Shoonya redirects the browser to a URL
            # containing `?code=<auth_code>` or `#...code=<auth_code>`.
            print("[INFO] Polling browser redirect URL for OAuth code (Strategy 1)...")
            start = time.time()
            while time.time() - start < 20:
                try:
                    current = driver.current_url or ''
                    auth_code = _extract_code_from_url(current)
                    if auth_code:
                        print("[OK] Auth code captured via current_url redirect. Strategy 1 success.")
                        break
                    # Also check the page source for code= in embedded links / meta-refresh
                    src = driver.page_source or ''
                    # Look for code= in href/action attributes in page source
                    code_match = re.search(r'code=([A-Za-z0-9_\-]{10,})', src)
                    if code_match:
                        auth_code = code_match.group(1)
                        print("[OK] Auth code captured via page_source scan. Strategy 2 success.")
                        break
                except Exception:
                    pass
                time.sleep(0.5)

            # ── Strategy 3 (LEGACY FALLBACK): Performance log scan ─────────────
            # Only reached if Strategies 1+2 failed (e.g., old Chrome that has
            # performance logging but doesn't update current_url on redirect).
            if not auth_code:
                print("[INFO] Strategies 1+2 failed. Attempting legacy performance log scan (Strategy 3)...")
                start = time.time()
                while time.time() - start < 15:
                    dump_perf_logs(driver)
                    for entry in captured_logs:
                        try:
                            message = json.loads(entry['message'])['message']
                            params = message.get('params', {})
                            url = (params.get('request', {}).get('url', '')
                                   or params.get('response', {}).get('url', '')
                                   or params.get('url', ''))
                            if not url and 'headers' in params:
                                hdrs = params.get('headers', {})
                                url = hdrs.get('Location', '') or hdrs.get('location', '')
                            code = _extract_code_from_url(url)
                            if code:
                                auth_code = code
                                print("[OK] Auth code captured via performance log. Strategy 3 success.")
                                break
                        except Exception:
                            continue
                    if auth_code:
                        break
                    time.sleep(0.5)

            if not auth_code:
                print("[ERROR] All 3 strategies failed to capture auth code. Current URL: %s" % driver.current_url)

            if auth_code:
                # Exchange auth_code for access_token using proxy
                data_to_hash = (CLIENT_ID + SECRET_CODE + auth_code).encode('utf-8')
                checksum = hashlib.sha256(data_to_hash).hexdigest()
                
                payload = 'jData=' + json.dumps({
                    'code': auth_code,
                    'checksum': checksum,
                    'uid': USER_ID
                })
                
                headers = {'Content-Type': 'application/x-www-form-urlencoded'}
                proxy_val = get_proxy_url()
                proxies = {'http': proxy_val, 'https': proxy_val} if proxy_val else None
                r = requests.post(TOKEN_URL, data=payload, headers=headers, proxies=proxies, timeout=15)
                resp = r.json()
                
                if 'access_token' in resp:
                    cred['Access_token'] = resp['access_token']
                    cred['superToken']   = resp.get('susertoken', '')
                    cred['Account_ID']   = resp.get('actid', USER_ID)
                    
                    with open(cred_path, 'w') as f:
                        yaml.dump(cred, f, default_flow_style=False)
                    return resp['access_token']
        finally:
            if driver is not None:
                try:
                    driver.quit()
                except Exception:
                    pass
        return None

    def place_basket(self, orders):
        resp_err = 0
        resp_ok  = 0
        result   = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
            future_to_url = {executor.submit(self.place_order, order): order for order in orders}
            for future in concurrent.futures.as_completed(future_to_url):
                try:
                    result.append(future.result())
                    resp_ok += 1
                except Exception as exc:
                    print(exc)
                    resp_err += 1
        return result
                 
    def placeOrder(self, order: Order):
        ret = self.place_order(buy_or_sell=order.buy_or_sell, product_type=order.product_type,
                               exchange=order.exchange, tradingsymbol=order.tradingsymbol, 
                               quantity=order.quantity, discloseqty=order.discloseqty, price_type=order.price_type, 
                               price=order.price, trigger_price=order.trigger_price,
                               retention=order.retention, remarks=order.remarks)
        return ret
