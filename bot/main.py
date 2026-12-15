import asyncio
import logging
import os
import sqlite3
from datetime import datetime, timezone
from typing import Any

import aiohttp
import discord
from discord.ext import commands, tasks
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("cswa")

DISCORD_TOKEN = os.environ["DISCORD_TOKEN"]
POLL_SECONDS = max(30, int(os.getenv("POLL_SECONDS", "45")))
NWS_USER_AGENT = os.getenv("NWS_USER_AGENT", "CarolinaSevereWeatherAlertsHQ/0.1 (contact: configure-me)")
DATABASE_PATH = os.getenv("DATABASE_PATH", "data/alerts.sqlite3")
STATES = ["NC", "SC", "VA", "KY", "TN", "GA"]

# The channel slug is lowercase because Discord normalizes text-channel names.
# The office identifier and display name are retained for logs and documentation.
OFFICES = {
    "KRAH": {"name": "Raleigh, NC", "aliases": ["raleigh"]},
    "KGSP": {"name": "Greenville-Spartanburg, SC", "aliases": ["greenville-spartanburg", "greenville spartanburg"]},
    "KCAE": {"name": "Columbia, SC", "aliases": ["columbia"]},
    "KCHS": {"name": "Charleston, SC", "aliases": ["charleston"]},
    "KILM": {"name": "Wilmington, NC", "aliases": ["wilmington"]},
    "KMHX": {"name": "Morehead City, NC", "aliases": ["morehead city"]},
    "KRNK": {"name": "Blacksburg, VA", "aliases": ["blacksburg"]},
    "KAKQ": {"name": "Wakefield, VA", "aliases": ["wakefield"]},
    "KLWX": {"name": "Baltimore/Washington, DC/MD/VA", "aliases": [" baltimore/washington", " baltimore-washington", "sterling"]},
    "KLMK": {"name": "Louisville, KY", "aliases": ["louisville"]},
    "KJKL": {"name": "Jackson, KY", "aliases": ["jackson ky", "jackson, ky"]},
    "KPAH": {"name": "Paducah, KY", "aliases": ["paducah"]},
    "KOHX": {"name": "Nashville, TN", "aliases": ["nashville"]},
    "KMRX": {"name": "Morristown, TN", "aliases": ["morristown"]},
    "KMEG": {"name": "Memphis, TN", "aliases": ["memphis"]},
    "KFFC": {"name": "Peachtree City/Atlanta, GA", "aliases": ["peachtree city", "atlanta"]},
}

def init_db() -> None:
    os.makedirs(os.path.dirname(DATABASE_PATH) or ".", exist_ok=True)
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS posted_alerts (
            alert_id TEXT PRIMARY KEY,
            office_id TEXT NOT NULL,
            status TEXT NOT NULL,
            last_seen TEXT NOT NULL
        )""")

def office_from_alert(props: dict[str, Any]) -> str | None:
    """Resolve the issuing WFO from NWS sender metadata; never guess from state."""
    sender = str(props.get("senderName") or "").lower()
    # Explicit WFO code/name hints, when supplied by the feed.
    for office_id, info in OFFICES.items():
        if office_id.lower() in sender:
            return office_id
        if any(alias.strip() in sender for alias in info["aliases"]):
            return office_id
    # Some sender names are formatted as 'NWS Raleigh NC' rather than a WFO code.
    return None

def channel_slug(office_id: str) -> str:
    return office_id.lower()

def iso(value: str | None) -> str:
    if not value:
        return "Not specified"
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    except ValueError:
        return value

def was_posted(alert_id: str) -> bool:
    with sqlite3.connect(DATABASE_PATH) as db:
        return db.execute("SELECT 1 FROM posted_alerts WHERE alert_id=?", (alert_id,)).fetchone() is not None

def mark_posted(alert_id: str, office_id: str, status: str) -> None:
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute("""INSERT INTO posted_alerts(alert_id, office_id, status, last_seen)
                      VALUES(?,?,?,?)
                      ON CONFLICT(alert_id) DO UPDATE SET status=excluded.status,
                      last_seen=excluded.last_seen""",
                   (alert_id, office_id, status, datetime.now(timezone.utc).isoformat()))

intents = discord.Intents.default()
bot = commands.Bot(command_prefix="!", intents=intents)
setup_lock = asyncio.Lock()
CATEGORY_NAME = "NWS OFFICE ALERTS"

async def ensure_server_layout(guild: discord.Guild) -> None:
    """Create the WFO category and channels idempotently at bot startup."""
    async with setup_lock:
        category = discord.utils.get(guild.categories, name=CATEGORY_NAME)
        if category is None:
            category = await guild.create_category(CATEGORY_NAME, reason="Automatic setup for Carolina Severe Weather Alerts HQ")
            log.info("Created category %s in %s", CATEGORY_NAME, guild.name)
        for office_id, info in OFFICES.items():
            slug = channel_slug(office_id)
            channel = discord.utils.get(guild.text_channels, name=slug)
            if channel is None:
                await guild.create_text_channel(slug, category=category, topic=f"NWS alerts issued by {office_id} — {info[\"name\"]}", reason="Automatic NWS office channel setup")
                log.info("Created #%s in %s", slug, guild.name)
            elif channel.category_id != category.id:
                await channel.edit(category=category, reason="Place WFO channel in NWS OFFICE ALERTS")
                log.info("Moved #%s into %s", slug, CATEGORY_NAME)
setup_lock = asyncio.Lock()
CATEGORY_NAME = "NWS OFFICE ALERTS"

async def ensure_server_layout(guild: discord.Guild) -> None:
    """Create the single NWS office category and its channels, without duplicates."""
    async with setup_lock:
        category = discord.utils.get(guild.categories, name=CATEGORY_NAME)
        if category is None:
            category = await guild.create_category(
                CATEGORY_NAME,
                reason="Automatic setup for Carolina Severe Weather Alerts HQ",
            )
            log.info("Created category %s in %s", CATEGORY_NAME, guild.name)

        for office_id, info in OFFICES.items():
            slug = channel_slug(office_id)
            channel = discord.utils.get(guild.text_channels, name=slug)
            if channel is None:
                await guild.create_text_channel(
                    slug, category=category,
                    topic=f"NWS alerts issued by {office_id} — {info['name']}",
                    reason="Automatic NWS office channel setup",
                )
                log.info("Created #%s in %s", slug, guild.name)
            elif channel.category_id != category.id:
                await channel.edit(
                    category=category,
                    reason="Place NWS office channel in the NWS OFFICE ALERTS category",
                )
                log.info("Moved #%s into %s", slug, CATEGORY_NAME)

async def fetch_state_alerts(session: aiohttp.ClientSession, state: str) -> list[dict[str, Any]]:
    url = f"https://api.weather.gov/alerts/active?area={state}"
    async with session.get(url, headers={"User-Agent": NWS_USER_AGENT, "Accept": "application/geo+json"}) as response:
        response.raise_for_status()
        payload = await response.json()
        return payload.get("features", [])

async def deliver_alert(feature: dict[str, Any]) -> None:
    props = feature.get("properties") or {}
    alert_id = str(feature.get("id") or props.get("id") or "")
    if not alert_id or was_posted(alert_id):
        return

    office_id = office_from_alert(props)
    if not office_id:
        log.warning("Unmapped NWS senderName=%r alert=%r; not posting to a potentially incorrect office",
                    props.get("senderName"), props.get("event"))
        return

    channel = discord.utils.get(bot.get_all_channels(), name=channel_slug(office_id))
    if channel is None:
        log.warning("Missing Discord channel #%s for %s (%s)", channel_slug(office_id), office_id, OFFICES[office_id]["name"])
        return

    event = props.get("event") or "NWS Alert"
    title = f"{event} — {office_id}"
    description = props.get("headline") or props.get("description") or "No additional details supplied."
    if len(description) > 3900:
        description = description[:3897] + "..."

    color = discord.Color.red() if "warning" in event.lower() else discord.Color.orange()
    embed = discord.Embed(title=title, description=description, color=color,
                          url=props.get("web") or feature.get("id"))
    embed.add_field(name="Office", value=f"{office_id} — {OFFICES[office_id]['name']}", inline=False)
    embed.add_field(name="Severity", value=props.get("severity") or "Unknown", inline=True)
    embed.add_field(name="Urgency", value=props.get("urgency") or "Unknown", inline=True)
    embed.add_field(name="Certainty", value=props.get("certainty") or "Unknown", inline=True)
    embed.add_field(name="Effective", value=iso(props.get("effective")), inline=True)
    embed.add_field(name="Expires", value=iso(props.get("expires")), inline=True)
    embed.add_field(name="Status", value=props.get("status") or "Unknown", inline=True)
    embed.set_footer(text="Carolina Severe Weather Alerts HQ • National Weather Service")
    await channel.send(embed=embed)
    mark_posted(alert_id, office_id, props.get("messageType") or "Alert")
    log.info("Posted %s from %s to #%s", event, office_id, channel.name)

@tasks.loop(seconds=POLL_SECONDS)
async def poll_nws() -> None:
    timeout = aiohttp.ClientTimeout(total=25)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        for state in STATES:
            try:
                features = await fetch_state_alerts(session, state)
                for feature in features:
                    await deliver_alert(feature)
            except Exception:
                log.exception("NWS polling failed for %s", state)
            await asyncio.sleep(0.5)

@poll_nws.before_loop
async def before_poll() -> None:
    await bot.wait_until_ready()

@bot.event
async def on_ready() -> None:
    log.info("Logged in as %s (%s)", bot.user, bot.user.id if bot.user else "?")
    for guild in bot.guilds:
        try:
            await ensure_server_layout(guild)
        except discord.Forbidden:
            log.exception(
                "Cannot create channels in %s. Grant the bot Manage Channels permission.",
                guild.name,
            )
        except Exception:
            log.exception("Automatic channel setup failed in %s", guild.name)
    if not poll_nws.is_running():
        poll_nws.start()

@bot.command(name="offices")
async def offices(ctx: commands.Context) -> None:
    lines = [f"`{code}` — {info['name']} → `#{channel_slug(code)}`" for code, info in OFFICES.items()]
    await ctx.reply("**Configured NWS offices**\n" + "\n".join(lines), mention_author=False)

if __name__ == "__main__":
    init_db()
    bot.run(DISCORD_TOKEN)
