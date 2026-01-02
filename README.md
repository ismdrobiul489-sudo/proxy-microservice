# Proxy Scraper Microservice

A standalone FastAPI microservice for scraping, verifying, and serving high-quality HTTP/HTTPS proxies.

## Features

- **Smart Blacklist System**: Dead proxies are tracked and banned for 6 hours after 3 failures
- **Multi-Source Scraping**: Fetches from 7+ verified proxy sources
- **Parallel Verification**: Tests 300 proxies per cycle with 20 workers
- **Auto-Refresh**: Updates proxy list every 5 minutes
- **Multiple Formats**: JSON for servers, TXT for browsers

## API Endpoints

### `GET /` - Health Check
Returns service status and statistics.

### `GET /list` - Browser View (TXT)
Human-readable proxy list for monitoring:
```
http://123.45.67.89:8080 | 82ms
http://98.76.54.32:3128 | 120ms
...
```

### `GET /proxies` - Server API (JSON)
Bulk proxy list for automated consumption:
```json
{
  "proxies": [
    {"url": "http://...", "latency_ms": 82},
    ...
  ],
  "count": 87
}
```

### `GET /stats` - Detailed Metrics
Performance statistics and configuration info.

## Local Testing

```bash
# Install dependencies
pip install -r requirements.txt

# Run server
uvicorn main:app --reload --port 8080

# Test endpoints
curl http://localhost:8080/
curl http://localhost:8080/list
curl http://localhost:8080/proxies
curl http://localhost:8080/stats
```

## Deploy to Render

1. Push to GitHub
2. Connect repository to Render
3. Select `render.yaml` blueprint
4. Deploy!

Or use Dockerfile for manual deployment.

## Configuration

Edit `main.py` to adjust:
- `SCRAPE_INTERVAL = 300` (5 minutes)
- `TEST_PROXIES_PER_CYCLE = 300`
- `MAX_WORKERS = 20`
- `KEEP_TOP_N = 100`
- `BLACKLIST_STRIKE_LIMIT = 3`
- `BLACKLIST_BAN_HOURS = 6`

## Integration Example

```python
import requests
import random

# Fetch proxy pool
response = requests.get("https://your-service.onrender.com/proxies")
proxy_pool = response.json()["proxies"]

# Use random proxy
proxy = random.choice(proxy_pool)
your_request = requests.get("...", proxies={"http": proxy["url"]})
```

## License

MIT
