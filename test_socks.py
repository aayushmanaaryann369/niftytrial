import os
import requests
import dotenv

dotenv.load_dotenv()
my_socks_ip = os.getenv("MY_STATIC_PROXY_IP")
my_socks_user = os.getenv("PROXY_USER")
my_socks_pass = os.getenv("PROXY_PASS")

print(f"SOCKS IP: {my_socks_ip}")
print(f"SOCKS User: {my_socks_user}")

if my_socks_ip:
    proxy_url = f"socks5h://{my_socks_user}:{my_socks_pass}@{my_socks_ip}:1080"
    print(f"Proxy URL: {proxy_url}")
    proxies = {
        "http": proxy_url,
        "https": proxy_url
    }
    try:
        r = requests.get("https://api.shoonya.com/NorenWClientAPI/", proxies=proxies, timeout=10)
        print(f"SOCKS5 proxy success: {r.status_code}")
    except Exception as e:
        print(f"SOCKS5 proxy failed: {e}")
else:
    print("SOCKS proxy IP is not set in .env")
