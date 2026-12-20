import os
import sys
import yaml
import pyotp
import time
import requests
import hashlib
import json
import re
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from urllib.parse import urlparse, parse_qs

# Load credentials
cred_path = 'cred.yml'
with open(cred_path) as f:
    cred = yaml.safe_load(f)

CLIENT_ID   = str(cred['client_id']).strip()
USER_ID     = str(cred.get('UID') or cred.get('userid')).strip()
PASSWORD    = str(cred['password']).strip()
TOTP_SECRET = str(cred['twoFA']).strip()
SECRET_CODE = str(cred.get('Secret_Code') or cred.get('api_secret')).strip()
LOGIN_URL   = f'https://api.shoonya.com/OAuthlogin/investor-entry-level/login?api_key={CLIENT_ID}&route_to={USER_ID}'
TOKEN_URL   = "https://api.shoonya.com/NorenWClientAPI/GenAcsTok"

print("=" * 60)
print("  AUTOMATED OAUTH LOGIN & TOKEN REFRESH")
print("=" * 60)
print("Navigating to login page...")

options = webdriver.ChromeOptions()
options.add_argument('--headless=new')
options.add_argument('--no-sandbox')
options.add_argument('--disable-dev-shm-usage')
options.set_capability('goog:loggingPrefs', {'performance': 'ALL'})

driver = webdriver.Chrome(options=options)
wait   = WebDriverWait(driver, 30)

captured_logs = []

def dump_logs(driver):
    try:
        logs = driver.get_log('performance')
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
    
    print(f"Entering credentials: UID={USER_ID}, Password=***, TOTP={otp_value}")
    
    btn = wait.until(EC.element_to_be_clickable((By.XPATH, "//button[normalize-space()='LOGIN']")))
    btn.click()
    print("Clicked LOGIN. Polling for redirect code...")
    
    start = time.time()
    auth_code = None
    while time.time() - start < 15:
        dump_logs(driver)
        
        for entry in captured_logs:
            try:
                message = json.loads(entry['message'])['message']
                params = message.get('params', {})
                url = params.get('request', {}).get('url', '') or params.get('response', {}).get('url', '') or params.get('url', '')
                if not url and 'headers' in params:
                    headers = params.get('headers', {})
                    url = headers.get('Location', '') or headers.get('location', '')
                
                # Capture code even if it's behind a hash fragment like /#/?code=
                if 'code=' in url:
                    # Match code parameter directly
                    match = re.search(r'[?&]code=([^&/]+)', url)
                    if match:
                        auth_code = match.group(1)
                        print("SUCCESSFULLY CAPTURED AUTH CODE:", auth_code)
                        break
            except Exception:
                continue
        if auth_code:
            break
        time.sleep(0.5)
        
    if auth_code:
        # Exchange auth_code for access_token using the Webshare proxy
        PROXY = 'http://sfavklwn:vijf467jtyq8@64.137.96.74:6641'
        data_to_hash = (CLIENT_ID + SECRET_CODE + auth_code).encode('utf-8')
        checksum = hashlib.sha256(data_to_hash).hexdigest()
        
        payload = 'jData=' + json.dumps({
            'code': auth_code,
            'checksum': checksum,
            'uid': USER_ID
        })
        
        headers = {'Content-Type': 'application/x-www-form-urlencoded'}
        print("Sending token exchange request to Shoonya via proxy...")
        
        r = requests.post(TOKEN_URL, data=payload, headers=headers, proxies={'http': PROXY, 'https': PROXY}, timeout=15)
        print(f"Token exchange HTTP {r.status_code}: {r.text}")
        
        resp = r.json()
        if 'access_token' in resp:
            cred['Access_token'] = resp['access_token']
            cred['superToken']   = resp.get('susertoken', '')
            cred['Account_ID']   = resp.get('actid', USER_ID)
            
            with open(cred_path, 'w') as f:
                yaml.dump(cred, f, default_flow_style=False)
            print("[OK] cred.yml updated with fresh access token!")
        else:
            print("[FAIL] Failed to retrieve access_token from response.")
            sys.exit(1)
    else:
        print("[FAIL] Authentication failed.")
        sys.exit(1)
finally:
    driver.quit()
