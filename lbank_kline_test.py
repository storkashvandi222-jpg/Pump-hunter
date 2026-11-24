
import requests
import json

BASE = "https://lbkperp.lbank.com"
PRODUCT_GROUP = "SwapU"
SYMBOL = "BTCUSDT"

# Exploratory endpoint candidates only; none is confirmed.
CANDIDATES = [
    "kline",
    "klines",
    "marketKline",
    "historyKline",
]

PARAMS = {
    "productGroup": PRODUCT_GROUP,
    "symbol": SYMBOL,
    "interval": "1h",
    "limit": 5,
}

print("LBANK FUTURES KLINE DISCOVERY TEST", flush=True)

for name in CANDIDATES:
    url = f"{BASE}/cfd/openApi/v1/pub/{name}"

    print(f"\nTesting: {url}", flush=True)

    try:
        response = requests.get(
            url,
            params=PARAMS,
            timeout=10
        )

        print("HTTP:", response.status_code, flush=True)

        try:
            data = response.json()
            print(
                json.dumps(data, ensure_ascii=False)[:2500],
                flush=True
            )

            if response.status_code == 200 and data:
                print("NON-EMPTY JSON RESPONSE", flush=True)

        except ValueError:
            print(response.text[:500], flush=True)

    except Exception as e:
        print("ERROR:", type(e).__name__, str(e), flush=True)

print("\nDISCOVERY TEST FINISHED", flush=True)
