import asyncio
import json
import os
import ssl
import certifi
import websockets
import requests
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

# ─── SSL ──────────────────────────────────────────────────────────────────────
ssl_context = ssl.create_default_context(cafile=certifi.where())

# ─── CONFIG ───────────────────────────────────────────────────────────────────
TELEGRAM_BOT_TOKEN           = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID             = os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_MILESTONE_BOT_TOKEN = os.getenv("TELEGRAM_MILESTONE_BOT_TOKEN")
TELEGRAM_MILESTONE_CHAT_ID   = os.getenv("TELEGRAM_MILESTONE_CHAT_ID")
SUPABASE_URL        = os.getenv("SUPABASE_URL")
SUPABASE_KEY        = os.getenv("SUPABASE_KEY")

PUMPFUN_WS_URL      = "wss://pumpportal.fun/api/data"

MIN_MIGRATION_MCAP  = 20_000     # USD — min mcap to alert on migration
TARGET_70K          = 70_000     # USD
TARGET_150K         = 150_000    # USD
TARGET_1M           = 1_000_000  # USD
DEAD_MCAP           = 4_000      # USD — remove token if mcap drops below this

SCAN_INTERVAL       = 60         # seconds — scan all active tokens
SCAN_INTERVAL_150K  = 900        # seconds — scan 150k tokens every 15 min
# ──────────────────────────────────────────────────────────────────────────────

HEADERS = {
    "apikey": SUPABASE_KEY,
    "Authorization": f"Bearer {SUPABASE_KEY}",
    "Content-Type": "application/json",
    "Prefer": "resolution=merge-duplicates",
}

# ─── STATE ────────────────────────────────────────────────────────────────────
tracked: dict[str, dict] = {}

# Separate daily counters for each category
counters = {
    "migration": 0,
    "70k":       0,
    "150k":      0,
    "1m":        0,
}
last_reset_date = datetime.now(timezone.utc).date()
last_150k_scan  = datetime.now(timezone.utc)


def get_number(category: str) -> int:
    global last_reset_date
    today = datetime.now(timezone.utc).date()
    if today != last_reset_date:
        for k in counters:
            counters[k] = 0
        last_reset_date = today
    counters[category] += 1
    return counters[category]


# ─── PUMP.FUN APIS ────────────────────────────────────────────────────────────

def fetch_coin_metadata(mint: str, retries: int = 3, delay: float = 2.0) -> dict:
    """Advanced API v2 — used for migration: name, ticker, image, socials, mcap."""
    import time
    for attempt in range(retries):
        try:
            resp = requests.get(
                f"https://advanced-api-v2.pump.fun/coins/metadata/{mint}",
                timeout=8
            )
            if resp.status_code == 200:
                data = resp.json()
                if data.get("name") or data.get("ticker"):
                    return data
            if attempt < retries - 1:
                print(f"[API] metadata attempt {attempt+1} failed — retrying in {delay}s")
                time.sleep(delay)
        except Exception as e:
            print(f"[API] fetch_coin_metadata error: {e}")
            if attempt < retries - 1:
                time.sleep(delay)
    return {}


def fetch_mcap_batch(mints: list[str]) -> dict[str, float]:
    """
    Advanced API v2 batch endpoint — fetches full coin data for up to 50 mints at once.
    Returns dict of {mint: usd_market_cap}.
    """
    results = {}
    # Split into chunks of 50
    for i in range(0, len(mints), 50):
        chunk = mints[i:i+50]
        try:
            resp = requests.post(
                "https://advanced-api-v2.pump.fun/coins/mints",
                json={"mints": chunk},
                timeout=10,
            )
            if resp.status_code in (200, 201):
                data = resp.json()
                # Response is a list or dict — handle both
                coins = data if isinstance(data, list) else data.get("data", [])
                for coin in coins:
                    mint = coin.get("coinMint") or coin.get("mint", "")
                    mcap = float(coin.get("marketCap", 0) or 0)
                    ath  = float(coin.get("allTimeHighMarketCap", 0) or 0)
                    if mint:
                        results[mint] = (mcap, ath)
            else:
                print(f"[API] batch status {resp.status_code}: {resp.text[:80]}")
        except Exception as e:
            print(f"[API] fetch_mcap_batch error: {e}")
    return results


# ─── SUPABASE ─────────────────────────────────────────────────────────────────

def db_insert(token: dict):
    try:
        requests.post(
            f"{SUPABASE_URL}/rest/v1/tracked_tokens",
            headers=HEADERS,
            json={
                "mint":             token["mint"],
                "name":             token["name"],
                "symbol":           token["symbol"],
                "migrated_at":      token["migrated_at"],
                "image_uri":        token.get("image_uri", ""),
                "twitter":          token.get("twitter", ""),
                "website":          token.get("website", ""),
                "migration_number": token.get("migration_number", 0),
                "hit_70k":          False,
                "hit_150k":         False,
                "hit_1m":           False,
            },
            timeout=8,
        )
    except Exception as e:
        print(f"[DB] insert error: {e}")


def db_update(mint: str, fields: dict):
    try:
        requests.patch(
            f"{SUPABASE_URL}/rest/v1/tracked_tokens?mint=eq.{mint}",
            headers=HEADERS,
            json=fields,
            timeout=8,
        )
    except Exception as e:
        print(f"[DB] update error: {e}")


def db_delete(mint: str):
    try:
        requests.delete(
            f"{SUPABASE_URL}/rest/v1/tracked_tokens?mint=eq.{mint}",
            headers=HEADERS,
            timeout=8,
        )
    except Exception as e:
        print(f"[DB] delete error: {e}")


def db_load_all() -> list:
    try:
        resp = requests.get(
            f"{SUPABASE_URL}/rest/v1/tracked_tokens?select=*",
            headers=HEADERS,
            timeout=8,
        )
        return resp.json() if resp.status_code == 200 else []
    except Exception as e:
        print(f"[DB] load error: {e}")
        return []


# ─── HELPERS ──────────────────────────────────────────────────────────────────

def fmt_time_since(migrated_at: str) -> str:
    try:
        migrated = datetime.fromisoformat(migrated_at)
        if migrated.tzinfo is None:
            migrated = migrated.replace(tzinfo=timezone.utc)
        diff       = datetime.now(timezone.utc) - migrated
        total_secs = int(diff.total_seconds())
        hours, rem = divmod(total_secs, 3600)
        mins, secs = divmod(rem, 60)
        if hours > 0:
            return f"{hours}h {mins}m"
        elif mins > 0:
            return f"{mins}m {secs}s"
        return f"{secs}s"
    except:
        return "Unknown"


def fmt_mcap(usd: float) -> str:
    if usd >= 1_000_000:
        return f"${usd/1_000_000:.2f}M"
    elif usd >= 1_000:
        return f"${usd/1_000:.0f}K"
    return f"${usd:,.0f}"


# ─── TELEGRAM ─────────────────────────────────────────────────────────────────

def _send(bot_token: str, chat_id: str, message: str, image_url: str = None):
    try:
        if image_url:
            resp = requests.post(
                f"https://api.telegram.org/bot{bot_token}/sendPhoto",
                json={"chat_id": chat_id, "photo": image_url,
                      "caption": message, "parse_mode": "HTML"},
                timeout=10,
            )
            if resp.ok:
                return
        requests.post(
            f"https://api.telegram.org/bot{bot_token}/sendMessage",
            json={"chat_id": chat_id, "text": message,
                  "parse_mode": "HTML", "disable_web_page_preview": True},
            timeout=10,
        )
    except Exception as e:
        print(f"[Telegram error] {e}")


def send_telegram(message: str, image_url: str = None):
    """Migration bot."""
    _send(TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, message, image_url)


def send_telegram_milestone(message: str, image_url: str = None):
    """Milestone bot."""
    _send(TELEGRAM_MILESTONE_BOT_TOKEN, TELEGRAM_MILESTONE_CHAT_ID, message, image_url)


def build_links(token: dict) -> str:
    mint    = token["mint"]
    twitter = token.get("twitter", "")
    website = token.get("website", "")
    links   = [f"<a href='https://pump.fun/{mint}'>🔗 Pump.fun</a>"]
    if twitter:
        links.append(f"<a href='{twitter}'>🐦 Twitter</a>")
    if website:
        links.append(f"<a href='{website}'>🌐 Website</a>")
    return "  |  ".join(links)


def format_migration_alert(token: dict, time_to_grad: str) -> str:
    number = token["migration_number"]
    name   = token["name"]
    symbol = token["symbol"]
    mint   = token["mint"]
    return (
        f"🎓 <b>#{number} {name} (${symbol}) Migration</b>\n\n"
        f"Time to Graduate: {time_to_grad}\n\n"
        f"<code>{mint}</code>\n\n"
        f"{build_links(token)}"
    )


def format_milestone_alert(token: dict, label: str, emoji: str, number: int) -> str:
    name      = token["name"]
    symbol    = token["symbol"]
    mint      = token["mint"]
    time_took = fmt_time_since(token["migrated_at"])
    return (
        f"{emoji} <b>#{number} {name} (${symbol}) Reached {label}</b>\n\n"
        f"Time to Reached: {time_took}\n\n"
        f"<code>{mint}</code>\n\n"
        f"{build_links(token)}"
    )


# ─── MIGRATION HANDLER ────────────────────────────────────────────────────────

async def handle_migration(data: dict):
    mint = data.get("mint")
    if not mint or mint in tracked:
        return

    print(f"[🎓] Migration: {mint[:8]}... — fetching metadata")
    loop = asyncio.get_event_loop()

    # Fetch from advanced API v2
    meta     = await loop.run_in_executor(None, lambda: fetch_coin_metadata(mint))
    if not meta:
        print(f"[!] No metadata for {mint[:8]}... — skipped")
        return

    name      = meta.get("name", "Unknown")
    symbol    = meta.get("ticker", "???")
    mcap_usd  = float(meta.get("marketcap", 0) or 0)
    image_url = meta.get("imageUrl", "")
    twitter   = meta.get("twitter", "")
    website   = meta.get("website", "")

    print(f"[📊] {name} (${symbol}): mcap {fmt_mcap(mcap_usd)}")

    if mcap_usd < MIN_MIGRATION_MCAP:
        print(f"[~] {name}: below ${MIN_MIGRATION_MCAP:,} — skipped")
        return

    # Time to graduate
    creation_time = meta.get("creation_time", 0)
    if creation_time:
        created_dt = datetime.fromtimestamp(int(creation_time) / 1000, tz=timezone.utc)
        diff       = datetime.now(timezone.utc) - created_dt
        total_secs = int(diff.total_seconds())
        hours, rem = divmod(total_secs, 3600)
        mins, secs = divmod(rem, 60)
        if hours > 0:
            time_to_grad = f"{hours}h {mins}m"
        elif mins > 0:
            time_to_grad = f"{mins}m {secs}s"
        else:
            time_to_grad = f"{secs}s"
    else:
        time_to_grad = "Unknown"

    number = get_number("migration")
    now    = datetime.now(timezone.utc).isoformat()

    token = {
        "mint":             mint,
        "name":             name,
        "symbol":           symbol,
        "migrated_at":      now,
        "image_uri":        image_url,
        "twitter":          twitter,
        "website":          website,
        "migration_number": number,
        "hit_70k":          False,
        "hit_150k":         False,
        "hit_1m":           False,
    }

    tracked[mint] = token
    await loop.run_in_executor(None, lambda: db_insert(token))

    msg = format_migration_alert(token, time_to_grad)
    await loop.run_in_executor(None, lambda: send_telegram(msg, image_url))
    print(f"[✅] Migration alert #{number} — {name} (${symbol}) {fmt_mcap(mcap_usd)}")


# ─── MCAP SCANNER ─────────────────────────────────────────────────────────────

async def check_token(mint: str, token: dict, mcap_data: tuple):
    mcap_usd, ath_mcap = mcap_data if isinstance(mcap_data, tuple) else (mcap_data, 0.0)
    if mcap_usd == 0 and ath_mcap == 0:
        return

    name      = token["name"]
    image_url = token.get("image_uri", "")
    loop      = asyncio.get_event_loop()

    # Dead check — use current mcap only
    if mcap_usd > 0 and mcap_usd < DEAD_MCAP:
        print(f"[🗑] {name}: dead at {fmt_mcap(mcap_usd)} — removing")
        tracked.pop(mint, None)
        await loop.run_in_executor(None, lambda: db_delete(mint))
        return

    # Use ATH for milestone checks — never miss a milestone due to scan timing
    check_mcap = max(mcap_usd, ath_mcap)

    # 70K
    if not token["hit_70k"] and check_mcap >= TARGET_70K:
        token["hit_70k"] = True
        number = get_number("70k")
        await loop.run_in_executor(None, lambda: db_update(mint, {"hit_70k": True}))
        msg = format_milestone_alert(token, "70K", "🟢", number)
        await loop.run_in_executor(None, lambda: send_telegram_milestone(msg, image_url))
        print(f"[🟢] #{number} {name} hit 70K!")

    # 150K
    if not token["hit_150k"] and check_mcap >= TARGET_150K:
        token["hit_150k"] = True
        number = get_number("150k")
        await loop.run_in_executor(None, lambda: db_update(mint, {"hit_150k": True}))
        msg = format_milestone_alert(token, "150K", "🟣", number)
        await loop.run_in_executor(None, lambda: send_telegram_milestone(msg, image_url))
        print(f"[🟣] #{number} {name} hit 150K!")

    # 1M (only if already hit 150k)
    if token["hit_150k"] and not token["hit_1m"] and check_mcap >= TARGET_1M:
        token["hit_1m"] = True
        number = get_number("1m")
        await loop.run_in_executor(None, lambda: db_update(mint, {"hit_1m": True}))
        msg = format_milestone_alert(token, "1M", "🌻", number)
        await loop.run_in_executor(None, lambda: send_telegram_milestone(msg, image_url))
        print(f"[🌻] #{number} {name} hit 1M!")


async def scan_loop():
    global last_150k_scan
    while True:
        await asyncio.sleep(SCAN_INTERVAL)
        if not tracked:
            continue

        loop    = asyncio.get_event_loop()
        now     = datetime.now(timezone.utc)
        do_150k = (now - last_150k_scan).total_seconds() >= SCAN_INTERVAL_150K

        if do_150k:
            last_150k_scan = now

        to_scan = []
        for mint, token in list(tracked.items()):
            if not token["hit_150k"]:
                to_scan.append((mint, token))
            elif do_150k and not token["hit_1m"]:
                to_scan.append((mint, token))

        if not to_scan:
            continue

        # Batch fetch all mcaps in one/two requests
        mints     = [m for m, _ in to_scan]
        mcap_map  = await loop.run_in_executor(None, lambda: fetch_mcap_batch(mints))

        await asyncio.gather(*[
            check_token(m, t, mcap_map.get(m, (0.0, 0.0)))
            for m, t in to_scan
        ])

        print(f"[🔍] Successfully scanned {len(to_scan)} tokens")


# ─── WEBSOCKET ────────────────────────────────────────────────────────────────

async def listen():
    print("[*] Connecting to Pump.fun WebSocket...")
    while True:
        try:
            async with websockets.connect(
                PUMPFUN_WS_URL,
                ping_interval=30,
                ping_timeout=20,
                ssl=ssl_context,
            ) as ws:
                await ws.send(json.dumps({"method": "subscribeMigration"}))
                print("[*] Subscribed to migration events.\n")

                async for raw_msg in ws:
                    try:
                        data = json.loads(raw_msg)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(data, dict):
                        continue
                    if data.get("txType") == "migrate" or data.get("pool") == "raydium":
                        asyncio.create_task(handle_migration(data))

        except (websockets.ConnectionClosed, OSError) as e:
            print(f"[!] Connection lost: {e}. Reconnecting in 5s...")
            await asyncio.sleep(5)
        except Exception as e:
            print(f"[!] Unexpected error: {e}. Reconnecting in 10s...")
            await asyncio.sleep(10)


# ─── MAIN ─────────────────────────────────────────────────────────────────────

async def main():
    loop   = asyncio.get_event_loop()
    tokens = await loop.run_in_executor(None, db_load_all)
    for t in tokens:
        tracked[t["mint"]] = {
            "mint":             t["mint"],
            "name":             t["name"],
            "symbol":           t["symbol"],
            "migrated_at":      t["migrated_at"],
            "image_uri":        t.get("image_uri", ""),
            "twitter":          t.get("twitter", ""),
            "website":          t.get("website", ""),
            "migration_number": t.get("migration_number", 0),
            "hit_70k":          t.get("hit_70k", False),
            "hit_150k":         t.get("hit_150k", False),
            "hit_1m":           t.get("hit_1m", False),
        }

    print(f"Pump.fun Migration Tracker started.")
    print(f"Loaded {len(tracked)} tokens from DB.")
    print(f"Min migration mcap : ${MIN_MIGRATION_MCAP:,}")
    print(f"Targets            : 70K → 150K → 1M")
    print(f"Dead below         : ${DEAD_MCAP:,}")
    print(f"Scan interval      : {SCAN_INTERVAL}s")
    print(f"150K scan interval : {SCAN_INTERVAL_150K}s\n")

    await asyncio.gather(
        listen(),
        scan_loop(),
    )


if __name__ == "__main__":
    asyncio.run(main())