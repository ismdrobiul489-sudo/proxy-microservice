import requests
import threading
import time
import random
from datetime import datetime, timedelta
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Dict, Optional

app = FastAPI(title="Proxy Scraper Service", version="1.0.0")

# CORS configuration
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Configuration
SCRAPE_INTERVAL = 300  # 5 minutes
VERIFY_TIMEOUT = 15  # 15 seconds - balanced timeout for optimal proxy detection
MAX_WORKERS = 20
KEEP_TOP_N = 300
TEST_PROXIES_PER_CYCLE = 300
BLACKLIST_STRIKE_LIMIT = 3
BLACKLIST_BAN_HOURS = 6

# Proxy sources (HTTP/HTTPS only - compatible with requests library)
# TESTING: ProxyScrape ONLY (timeout=20 from URL)
PROXY_SOURCES = [
    "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http,socks4&proxy_format=protocolipport&format=text&timeout=20",
]
# GeoNode API (30 seconds update!) - ONLY SOURCE FOR TESTING!

# Global state
verified_proxies: List[Dict] = []
proxy_blacklist: Dict[str, Dict] = {}  # {proxy_url: {"fails": count, "last_fail": timestamp}}
last_update_time: Optional[datetime] = None
start_time = datetime.now()
data_lock = threading.Lock()  # Protects verified_proxies read/write


def is_blacklisted(proxy: str) -> bool:
    """Check if proxy is currently blacklisted"""
    if proxy not in proxy_blacklist:
        return False
    
    blacklist_info = proxy_blacklist[proxy]
    ban_until = blacklist_info["last_fail"] + timedelta(hours=BLACKLIST_BAN_HOURS)
    
    if datetime.now() > ban_until:
        # Ban expired, remove from blacklist
        del proxy_blacklist[proxy]
        return False
    
    return blacklist_info["fails"] >= BLACKLIST_STRIKE_LIMIT


def increment_failures(proxy: str):
    """Track proxy failure"""
    if proxy not in proxy_blacklist:
        proxy_blacklist[proxy] = {"fails": 0, "last_fail": datetime.now()}
    
    proxy_blacklist[proxy]["fails"] += 1
    proxy_blacklist[proxy]["last_fail"] = datetime.now()


def clear_failures(proxy: str):
    """Clear proxy failure count on success"""
    if proxy in proxy_blacklist:
        del proxy_blacklist[proxy]


def fetch_proxies_from_sources() -> set:
    """Fetch raw proxies from all sources"""
    raw_proxies = set()
    
    # Track if primary source was successful
    primary_success = False
    
    # --- PRIMARY SOURCE: ProxyScrape ---
    print(f"🔍 Fetching proxies from Primary Source (ProxyScrape)...")
    for i, source_url in enumerate(PROXY_SOURCES, 1):
        try:
            response = requests.get(source_url, timeout=30)
            if response.status_code == 200:
                count_before = len(raw_proxies)
                for line in response.text.splitlines():
                    line = line.strip()
                    if ":" in line and not line.startswith("#"):
                        # Fix parsing: Handle existing protocols (socks4://, http://, https://)
                        if "://" in line:
                            pass
                        else:
                            line = f"http://{line}"
                        
                        if not is_blacklisted(line):
                            raw_proxies.add(line)
                
                added_count = len(raw_proxies) - count_before
                print(f"  ✅ Primary Source {i}: Fetched {added_count} proxies")
                
                # Consider success if we got a decent amount of proxies (e.g. > 50)
                if added_count > 50:
                    primary_success = True
        except Exception as e:
            print(f"  ❌ Primary Source {i} failed: {str(e)[:50]}")

    # --- SECONDARY SOURCE: GeoNode (Failover) ---
    # Only run if Primary failed or yielded low results
    if not primary_success:
        print("⚠️ Primary source failed or insufficient data. Switching to Secondary Source (GeoNode)...")
        try:
            # Include both HTTP and SOCKS4 (no auth needed, fast!)
            # 500 limit (enough since we test 300/cycle)
            geonode_url = "https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&sort_by=lastChecked&sort_type=desc&protocols=http%2Chttps%2Csocks4"
            response = requests.get(geonode_url, timeout=30)
            if response.status_code == 200:
                data = response.json()
                geonode_count = 0
                
                # Sort by latency
                proxy_list = data.get("data", [])
                proxy_list.sort(key=lambda x: x.get("latency", 9999))
                
                for proxy_obj in proxy_list:
                    protocols = proxy_obj.get("protocols", [])
                    ip = proxy_obj.get("ip")
                    port = proxy_obj.get("port")
                    
                    if ip and port:
                        # Prefer HTTP first
                        if "http" in protocols or "https" in protocols:
                            proxy_url = f"http://{ip}:{port}"
                            if not is_blacklisted(proxy_url):
                                raw_proxies.add(proxy_url)
                                geonode_count += 1
                        # Then SOCKS4
                        elif "socks4" in protocols:
                            proxy_url = f"socks4://{ip}:{port}"
                            if not is_blacklisted(proxy_url):
                                raw_proxies.add(proxy_url)
                                geonode_count += 1
                
                print(f"  ✅ Secondary Source (GeoNode): Added {geonode_count} proxies")
        except Exception as e:
            print(f"  ❌ Secondary Source (GeoNode) failed: {str(e)[:50]}")
    else:
        print(f"✨ Primary Source successful ({len(raw_proxies)} proxies). Skipping Secondary.")
    print(f"🚫 Currently blacklisted: {len([p for p in proxy_blacklist.keys() if is_blacklisted(p)])}")
    return raw_proxies


def verify_proxy(proxy: str) -> Optional[Dict]:
    """Verify a single proxy and measure latency (supports HTTP and SOCKS4)"""
    if is_blacklisted(proxy):
        return None
    
    try:
        start = time.time()
        
        # Check if it's SOCKS4 proxy
        if proxy.startswith("socks4://"):
            # SOCKS4 proxy verification
            import socks
            import socket
            
            # Parse proxy
            proxy_host = proxy.replace("socks4://", "").split(":")[0]
            proxy_port = int(proxy.replace("socks4://", "").split(":")[1])
            
            # Configure SOCKS4
            socks.set_default_proxy(socks.SOCKS4, proxy_host, proxy_port)
            socket.socket = socks.socksocket
            
            response = requests.get(
                "http://httpbin.org/ip",
                timeout=VERIFY_TIMEOUT,
                headers={"User-Agent": "Mozilla/5.0"}
            )
            
            # Reset socket to default
            import importlib
            importlib.reload(socket)
        else:
            # HTTP/HTTPS proxy verification with MULTIPLE test URLs for better success rate
            # Professional proxy checkers use multiple endpoints!
            TEST_URLS = [
                "http://icanhazip.com",  # Simple IP return
                "http://checkip.amazonaws.com",  # AWS endpoint
                "http://api.ipify.org",  # Fast IP service
                "http://httpbin.org/ip"  # Last resort
            ]
            
            response = None
            last_error = None
            
            # Try each URL until one succeeds
            for test_url in TEST_URLS:
                try:
                    response = requests.get(
                        test_url,
                        proxies={"http": proxy, "https": proxy},
                        timeout=VERIFY_TIMEOUT,
                        headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
                    )
                    
                    # If successful, break
                    if response.status_code == 200:
                        break
                except requests.exceptions.RequestException as e:
                    last_error = e
                    continue  # Try next URL
            
            # If no URL worked, raise exception
            if response is None or response.status_code != 200:
                raise Exception(f"All test URLs failed")
        
        latency_ms = int((time.time() - start) * 1000)
        
        if response.status_code == 200 and latency_ms < 20000:  # Increased to 20s
            clear_failures(proxy)
            return {
                "url": proxy,
                "latency_ms": latency_ms,
                "verified_at": datetime.now().isoformat()
            }
        else:
            increment_failures(proxy)
    except Exception:
        increment_failures(proxy)
    
    return None


def verify_proxies_parallel(proxy_list: List[str]) -> List[Dict]:
    """Verify multiple proxies in parallel"""
    verified = []
    
    print(f"🔬 Verifying {len(proxy_list)} proxies with {MAX_WORKERS} workers...")
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(verify_proxy, proxy): proxy for proxy in proxy_list}
        
        for future in as_completed(futures):
            result = future.result()
            if result:
                verified.append(result)
                if len(verified) % 10 == 0:
                    print(f"  ✓ Found {len(verified)} working proxies...")
    
    return verified


def update_proxy_list():
    """Main update loop"""
    global verified_proxies, last_update_time
    
    while True:
        try:
            print("\n" + "="*60)
            print(f"🚀 Starting proxy update cycle at {datetime.now().strftime('%H:%M:%S')}")
            print("="*60)
            
            # Fetch raw proxies
            raw_proxies = fetch_proxies_from_sources()
            
            if not raw_proxies:
                print("⚠️ No proxies fetched, keeping old list")
                time.sleep(SCRAPE_INTERVAL)
                continue
            
            # Select random sample for testing
            test_sample = random.sample(
                list(raw_proxies), 
                min(len(raw_proxies), TEST_PROXIES_PER_CYCLE)
            )
            
            # Verify proxies
            new_verified = verify_proxies_parallel(test_sample)
            
            if new_verified:
                # Sort by latency and keep top N
                new_verified.sort(key=lambda x: x["latency_ms"])
                
                # Critial section: Update global list safely
                with data_lock:
                    verified_proxies = new_verified[:KEEP_TOP_N]
                    last_update_time = datetime.now()
                
                print(f"\n✅ Update complete!")
                print(f"   Working proxies: {len(verified_proxies)}")
                print(f"   Fastest: {verified_proxies[0]['latency_ms']}ms")
                print(f"   Slowest: {verified_proxies[-1]['latency_ms']}ms")
            else:
                print("⚠️ No working proxies found, keeping old list")
            
        except Exception as e:
            print(f"❌ Update cycle failed: {e}")
        
        print(f"\n💤 Sleeping for {SCRAPE_INTERVAL // 60} minutes...\n")
        time.sleep(SCRAPE_INTERVAL)


# Start background update thread
update_thread = threading.Thread(target=update_proxy_list, daemon=True)
update_thread.start()


@app.on_event("startup")
async def startup_event():
    print("🌟 Proxy Scraper Service Starting...")
    print("⏳ Initial proxy fetch will begin shortly...")


@app.get("/")
def health_check():
    """Health check endpoint"""
    uptime_seconds = int((datetime.now() - start_time).total_seconds())
    
    return {
        "status": "online",
        "service": "Proxy Scraper Microservice",
        "version": "1.0.0",
        "proxies_count": len(verified_proxies),
        "blacklisted_count": len([p for p in proxy_blacklist.keys() if is_blacklisted(p)]),
        "last_update": last_update_time.isoformat() if last_update_time else None,
        "uptime_seconds": uptime_seconds,
        "uptime_human": f"{uptime_seconds // 3600}h {(uptime_seconds % 3600) // 60}m"
    }


@app.get("/Proxy-list-TxT", response_class=PlainTextResponse)
def get_list():
    """Browser-friendly TXT format proxy list"""
    with data_lock:
        current_proxies = verified_proxies.copy() if verified_proxies else []
        current_last_update = last_update_time

    if not current_proxies:
        return "Proxy list is being generated. Please wait a few minutes..."
    
    output = []
    output.append(f"Proxy List - Last Updated: {current_last_update.strftime('%Y-%m-%d %H:%M:%S')}")
    output.append(f"Total Working Proxies: {len(current_proxies)}")
    output.append("=" * 50)
    output.append("")
    
    for proxy in current_proxies:
        output.append(f"{proxy['url']} | {proxy['latency_ms']}ms")
    
    return "\n".join(output)


@app.get("/Proxy-JSON")
def get_proxies():
    """Bulk verified proxy list (JSON) for server API"""
    with data_lock:
        current_proxies = verified_proxies.copy() if verified_proxies else []
        current_last_update = last_update_time

    if not current_proxies:
        return {
            "proxies": [],
            "count": 0,
            "message": "Proxy list is being generated. Please wait a few minutes.",
            "last_update": None
        }
    
    return {
        "proxies": current_proxies,
        "count": len(current_proxies),
        "last_update": current_last_update.isoformat() if current_last_update else None,
        "fastest_latency_ms": current_proxies[0]["latency_ms"],
        "slowest_latency_ms": current_proxies[-1]["latency_ms"]
    }

if __name__ == "__main__":
    import uvicorn
    import os
    # Start the server properly (Render uses PORT env var, local defaults to 8080)
    port = int(os.environ.get("PORT", 8080))
    print(f"🌟 Starting Proxy Service on port {port}...")
    uvicorn.run("main:app", host="0.0.0.0", port=port, reload=True)


@app.get("/stats")
def get_stats():
    """Detailed statistics"""
    with data_lock:
        current_proxies = verified_proxies.copy() if verified_proxies else []
        current_last_update = last_update_time

    if not current_proxies:
        return {"message": "No data yet"}
    
    latencies = [p["latency_ms"] for p in current_proxies]
    
    return {
        "total_proxies": len(current_proxies),
        "blacklisted_proxies": len([p for p in proxy_blacklist.keys() if is_blacklisted(p)]),
        "latency_stats": {
            "min_ms": min(latencies),
            "max_ms": max(latencies),
            "avg_ms": sum(latencies) // len(latencies),
            "median_ms": sorted(latencies)[len(latencies) // 2]
        },
        "top_10_fastest": current_proxies[:10],
        "last_update": current_last_update.isoformat() if current_last_update else None,
        "config": {
            "scrape_interval_seconds": SCRAPE_INTERVAL,
            "test_proxies_per_cycle": TEST_PROXIES_PER_CYCLE,
            "max_workers": MAX_WORKERS,
            "keep_top_n": KEEP_TOP_N,
            "blacklist_ban_hours": BLACKLIST_BAN_HOURS
        }
    }



