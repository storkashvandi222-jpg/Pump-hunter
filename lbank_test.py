
import requests
import json
import time

BASE = "https://lbkperp.lbank.com"
GROUP = "SwapU"

ENDPOINTS = {
    "server_time": "/cfd/openApi/v1/pub/getTime",
    "contracts": "/cfd/openApi/v1/pub/instrument",
    "market": "/cfd/openApi/v1/pub/marketData",
}

session = requests.Session()
session.headers.update({"User-Agent": "PumpHunter-LBank-Test/1.0"})

def test_api(name, path, params=None):
    print(f"\n{'='*45}")
    print("TEST:", name)

    try:
        response = session.get(
            BASE + path,
            params=params,
            timeout=20
        )

        print("HTTP:", response.status_code)
        response.raise_for_status()

        data = response.json()
        print("Response type:", type(data).__name__)

        if isinstance(data, dict):
            print("Success:", data.get("success"))
            print("Error:", data.get("error_code"))
            print("Message:", data.get("msg"))

        print("Sample:")
        print(json.dumps(data, ensure_ascii=False)[:1800])

        return data

    except Exception as e:
        print("FAILED:", repr(e))
        return None


print("PUMP HUNTER - LBANK FUTURES DIAGNOSTIC")
print("Time:", time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()))

server = test_api(
    "SERVER TIME",
    ENDPOINTS["server_time"]
)

contracts = test_api(
    "FUTURES CONTRACTS",
    ENDPOINTS["contracts"],
    {"productGroup": GROUP}
)

market = test_api(
    "FUTURES MARKET DATA",
    ENDPOINTS["market"],
    {"productGroup": GROUP}
)

def extract_rows(data):
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for key in ("data", "result"):
            value = data.get(key)
            if isinstance(value, list):
                return value
    return []

contract_rows = extract_rows(contracts)
market_rows = extract_rows(market)

print("\n" + "="*45)
print("FINAL DIAGNOSTIC")
print("Contracts:", len(contract_rows))
print("Market rows:", len(market_rows))

if contract_rows:
    print("\nContract fields:")
    print(list(contract_rows[0].keys()))

if market_rows:
    print("\nMarket fields:")
    print(list(market_rows[0].keys()))

print("\nFirst 10 contract symbols:")
for item in contract_rows[:10]:
    print(
        item.get("symbol"),
        item.get("baseCurrency"),
        item.get("clearCurrency"),
        item.get("priceCurrency")
    )

print("\nFirst 10 market symbols:")
for item in market_rows[:10]:
    print(
        item.get("symbol"),
        item.get("lastPrice"),
        item.get("volume"),
        item.get("turnover")
    )

print("\nDIAGNOSTIC FINISHED")
