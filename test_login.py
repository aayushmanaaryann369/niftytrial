import os
import sys
import time
import re
import yaml
import json
import pyotp
import requests
import hashlib
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC

import dotenv
dotenv.load_dotenv()

from api_helper import get_proxy_url, create_proxy_auth_extension

print("Starting Login Diagnostic Script...")

cred_path = 'cred.yml'
with open(cred_path, 'r') as f:
    cred = yaml.safe_load(f) or {}

CLIENT_ID   = str(cred['client_id']).strip()
USER_ID     = str(cred.get('UID') or cred.get('userid')).strip()
PASSWORD    = str(cred['password']).strip()
TOTP_SECRET = str(cred['twoFA']).strip()
SECRET_CODE = str(cred.get('Secret_Code') or cred.get('api_secret')).strip()
LOGIN_URL   = f'https://api.shoonya.com/OAuthlogin/investor-entry-level/login?api_key={CLIENT_ID}&route_to={USER_ID}'
TOKEN_URL   = "https://api.shoonya.com/NorenWClientAPI/GenAcsTok"

print(f"UID: {USER_ID}")
print(f"CLIENT_ID: {CLIENT_ID}")
print(f"LOGIN_URL: {LOGIN_URL}")

options = webdriver.ChromeOptions()
options.add_argument('--headless=new')
options.add_argument('--no-sandbox')
options.add_argument('--disable-dev-shm-usage')
options.add_argument('--disable-gpu')
options.add_argument('--remote-debugging-pipe')
options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})

proxy_val = get_proxy_url()
print(f"Proxy URL resolved: {proxy_val}")

if proxy_val:
    m = re.match(r'(socks5h?|https?)://([^:]+):([^@]+)@([^:]+):(\d+)', proxy_val)
    if m:
        scheme, p_user, p_pass, p_host, p_port = m.groups()
        chrome_scheme = 'socks5' if 'socks5' in scheme else 'http'
        plugin_path = os.path.join(os.path.dirname(__file__), 'proxy_auth_plugin.zip')
        create_proxy_auth_extension(p_host, p_port, p_user, p_pass, scheme=chrome_scheme, plugin_path=plugin_path)
        options.add_extension(plugin_path)
        print(f"Loaded proxy auth extension: {chrome_scheme}://{p_host}:{p_port}")
    else:
        m2 = re.match(r'(socks5h?|https?)://([^:]+):(\d+)', proxy_val)
        if m2:
            scheme, p_host, p_port = m2.groups()
            chrome_scheme = 'socks5' if 'socks5' in scheme else 'http'
            options.add_argument(f'--proxy-server={chrome_scheme}://{p_host}:{p_port}')
            print(f"Loaded proxy command line argument: {chrome_scheme}://{p_host}:{p_port}")

print("Launching Chrome...")
driver = webdriver.Chrome(options=options)
wait = WebDriverWait(driver, 30)

try:
    print("Navigating to LOGIN_URL...")
    driver.get(LOGIN_URL)
    
    print("Waiting for password field...")
    wait.until(EC.element_to_be_clickable((By.CSS_SELECTOR, "input[type='password']")))
    print("Password field is clickable!")
    
    all_inputs = driver.find_elements(By.CSS_SELECTOR, "input:not([type='hidden']):not([type='checkbox']):not([type='radio'])")
    visible_inputs = [inp for inp in all_inputs if inp.is_displayed()]
    print(f"Found {len(visible_inputs)} visible inputs.")
    
    if len(visible_inputs) < 3:
        print("Error: Less than 3 visible inputs found!")
        sys.exit(1)
        
    visible_inputs[0].click()
    visible_inputs[0].clear()
    visible_inputs[0].send_keys(USER_ID)
    print("Entered User ID.")
    
    visible_inputs[1].click()
    visible_inputs[1].clear()
    visible_inputs[1].send_keys(PASSWORD)
    print("Entered Password.")
    
    otp_value = pyotp.TOTP(TOTP_SECRET).now()
    print(f"TOTP generated: {otp_value}")
    visible_inputs[2].click()
    visible_inputs[2].clear()
    visible_inputs[2].send_keys(otp_value)
    print("Entered TOTP.")
    
    submit_btn = wait.until(EC.element_to_be_clickable((By.XPATH, "//button[normalize-space()='LOGIN']")))
    print("Clicking login button...")
    submit_btn.click()
    print("Login button clicked!")
    
    print("Waiting for redirect code...")
    auth_code = None
    start = time.time()
    captured_logs = []
    
    while time.time() - start < 15:
        try:
            logs = driver.get_log('performance')
            for entry in logs:
                captured_logs.append(entry)
        except Exception as e:
            print(f"Error reading logs: {e}")
            
        for entry in captured_logs:
            try:
                message = json.loads(entry['message'])['message']
                params = message.get('params', {})
                url = params.get('request', {}).get('url', '') or params.get('response', {}).get('url', '') or params.get('url', '')
                if not url and 'headers' in params:
                    headers = params.get('headers', {})
                    url = headers.get('Location', '') or headers.get('location', '')
                
                if 'code=' in url:
                    match = re.search(r'[?&]code=([^&/]+)', url)
                    if match:
                        auth_code = match.group(1)
                        print(f"Found Auth Code: {auth_code}")
                        break
            except Exception:
                continue
        if auth_code:
            break
        time.sleep(0.5)
        
    if auth_code:
        print("Exchanging auth code for token...")
        data_to_hash = (CLIENT_ID + SECRET_CODE + auth_code).encode('utf-8')
        checksum = hashlib.sha256(data_to_hash).hexdigest()
        
        payload = 'jData=' + json.dumps({
            'code': auth_code,
            'checksum': checksum,
            'uid': USER_ID
        })
        
        headers = {'Content-Type': 'application/x-www-form-urlencoded'}
        proxies = {'http': proxy_val, 'https': proxy_val} if proxy_val else None
        r = requests.post(TOKEN_URL, data=payload, headers=headers, proxies=proxies, timeout=15)
        resp = r.json()
        print(f"Exchange response: {resp}")
        if 'access_token' in resp:
            print("Login Successful!")
        else:
            print("Login Failed at token exchange step.")
    else:
        print("Auth code was not found in performance logs.")
        
finally:
    driver.quit()
    print("Driver closed.")
