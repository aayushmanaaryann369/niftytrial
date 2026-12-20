"""
refresh_token.py
----------------
Run this once whenever your Shoonya OAuth access_token expires.

Steps:
  1. Open this URL in your browser:
       https://api.shoonya.com/NorenWeb/authorize/oauth?client_id=FB2092_U&route_to=FB2092
  2. Log in with your Shoonya credentials + TOTP
  3. After login, you will be redirected to a URL containing  ?code=XXXXXXXX
  4. Copy the auth_code (the value after ?code=) and paste it below when prompted
  5. This script will call GenAcsTok to get a fresh access_token and save it to cred.yml
"""

import os
import json
import hashlib
import requests
import yaml

PROXY_URL = "http://sfavklwn:vijf467jtyq8@64.137.96.74:6641/"
os.environ["HTTP_PROXY"]  = PROXY_URL
os.environ["HTTPS_PROXY"] = PROXY_URL

with open("cred.yml") as f:
    cred = yaml.safe_load(f)

CLIENT_ID   = str(cred["client_id"]).strip()
SECRET_CODE = str(cred.get("Secret_Code") or cred.get("api_secret")).strip()
UID         = str(cred.get("UID") or cred.get("userid")).strip()
HOST        = "https://api.shoonya.com/NorenWClientAPI/"

print("=" * 60)
print("  SHOONYA TOKEN REFRESH")
print("=" * 60)
print()
print("Open this URL in your browser and log in:")
oauth_url = str(cred.get("oauth_url", "https://api.shoonya.com/NorenWeb/authorize/oauth"))
login_url = f"{oauth_url}?client_id={CLIENT_ID}&route_to={UID}"
print(f"\n  {login_url}\n")
print("After login, you'll be redirected. Copy the 'code' value from the redirect URL.")
print("It looks like: https://...?code=XXXXXXXXXXXX")
print()

auth_code = input("Paste auth_code here: ").strip()
if not auth_code:
    print("No auth_code provided. Exiting.")
    exit(1)

# Generate checksum: sha256(client_id + SECRET_CODE + auth_code)
data_to_hash = (CLIENT_ID + SECRET_CODE + auth_code).encode("utf-8")
checksum     = hashlib.sha256(data_to_hash).hexdigest()

body    = {"code": auth_code, "checksum": checksum, "uid": UID}
payload = "jData=" + json.dumps(body)
url     = HOST + "GenAcsTok"
headers = {"Content-Type": "application/x-www-form-urlencoded"}

print(f"\nPOSTing to {url}...")
r = requests.post(url, data=payload, headers=headers, timeout=15)
print(f"HTTP {r.status_code}: {r.text[:400]}")

d = json.loads(r.text)
if "access_token" in d:
    new_token     = d["access_token"]
    new_susr      = d.get("susertoken", "")
    new_refresh   = d.get("refresh_token", "")
    new_actid     = d.get("actid", UID)
    new_userid    = d.get("USERID", UID)

    print(f"\n[OK] New access_token: {new_token[:30]}...")

    # Save back to cred.yml
    cred["Access_token"] = new_token
    cred["superToken"]   = new_susr
    cred["Account_ID"]   = new_actid
    cred["UID"]          = new_userid

    with open("cred.yml", "w") as f:
        yaml.dump(cred, f, default_flow_style=False)

    print("[OK] cred.yml updated with fresh tokens.")
    print("\nYou can now run: python test_shoonya_atm_order.py")
else:
    print(f"\n[FAIL] Could not get access_token: {d.get('emsg', 'unknown error')}")
