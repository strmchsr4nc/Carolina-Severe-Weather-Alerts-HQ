import asyncio
import logging
import os
import re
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
OFFICES = {
    "KRAH": {"name": "Raleigh, NC", "aliases": ["raleigh"]},
    "KGSP": {"name": "Greenville-Spartanburg, SC", "aliases": ["greenville-spartanburg", "greenville spartanburg"]},
    "KCAE": {"name": "Columbia, SC", "aliases": ["columbia"]},
    "KCHS": {"name": "Charleston, SC", "aliases": ["charleston"]},
    "KILM": {"name": "Wilmington, NC", "aliases": ["wilmington"]},
    "KMHX": {"name": "Morehead City, NC", "aliases": ["morehead city"]},
    "KRNK": {"name": "Blacksburg, VA", "aliases": ["blacksburg"]},
    "KAKQ": {"name": "Wakefield, VA", "aliases": ["wakefield"]},
    "KLWX": {"name": "Baltimore/Washington, DC/MD/VA", "aliases": ["baltimore/washington", "baltimore-washington", "sterling"]},
    "KLMK": {"name": "Louisville, KY", "aliases": ["louisville"]},
    "KJKL": {"name": "Jackson, KY", "aliases": ["jackson ky", "jackson, ky"]},
    "KPAH": {"name": "Paducah, KY", "aliases": ["paducah"]},
    "KOHX": {"name": "Nashville, TN", "aliases": ["nashville"]},
    "KMRX": {"name": "Morristown, TN", "aliases": ["morristown"]},
    "KMEG": {"name": "Memphis, TN", "aliases": ["memphis"]},
    "KFFC": {"name": "Peachtree City/Atlanta, GA", "aliases": ["peachtree city", "atlanta"]},
}

CATEGORY_NAME = "NWS OFFICE ALERTS"
intents = discord.Intents.default()
bot = commands.Bot(command_prefix="!", intents=intents)
setup_lock = asyncio.Lock()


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
    """Resolve the issuing WFO from NWS sender metadata; never infer from affected state."""
    values = [props.get("senderName"), props.get("sender"), props.get("issuingOffice")]
    sender = " ".join(str(value) for value in values if value).strip()
    folded = sender.casefold()
    for office_id in OFFICES:
        if office_id.casefold() in folded:
            return office_id
    for office_id, info in OFFICES.items():
        if any(alias.casefold() in folded for alias in info["aliases"]):
            return office_id

    sender_name = str(props.get("senderName") or props.get("issuingOffice") or "").strip()
    if not sender_name:
        return None
    label = sender_name
    for prefix in ("National Weather Service", "NWS"):
        if label.casefold().startswith(prefix.casefold()):
            label = label[len(prefix):].strip(" :-")
            break
    slug = re.sub(r"[^a-z0-9]+", "-", label.casefold()).strip("-")
    if not slug:
        return None
    office_key = f"WFO-{slug}"
    OFFICES.setdefault(office_key, {"name": label, "aliases": []})
    return office_key


def channel_slug(office_id: str) -> str:
    """Return descriptive channel names such as wfo-gray-me."""
    info = OFFICES.get(office_id, {})
    label = str(info.get("name") or office_id)
    label = re.sub(r"^National Weather Service\\s+", "", label, flags=re.IGNORECASE)
    slug = re.sub(r"[^a-z0-9]+", "-", label.casefold()).strip("-")
    return f"wfo-{slug or office_id.lower()}"[:100]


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


async def ensure_server_layout(guild: discord.Guild) -> None:
    """Create WFO channels and rename legacy ID-only channels in place."""
    async with setup_lock:
        category = discord.utils.get(guild.categories, name=CATEGORY_NAME)
        if category is None:
            category = await guild.create_category(
                CATEGORY_NAME,
                reason="Automatic setup for Carolina Severe Weather Alerts HQ",
            )
            log.info("Created category %s in %s", CATEGORY_NAME, guild.name)
        for office_id, info in OFFICES.items():
            target_name = channel_slug(office_id)
            channel = discord.utils.get(guild.text_channels, name=target_name)
            if channel is None:
                channel = discord.utils.get(guild.text_channels, name=office_id.lower())
                if channel is not None:
                    await channel.edit(
                        name=target_name,
                        category=category,
                        topic=f"NWS alerts issued by {office_id} — {info['name']}",
                        reason="Rename legacy WFO channel to descriptive office format",
                    )
                    log.info("Renamed legacy #%s to #%s", office_id.lower(), target_name)
                    continue
                await guild.create_text_channel(
                    target_name,
                    category=category,
                    topic=f"NWS alerts issued by {office_id} — {info['name']}",
                    reason="Automatic setup for NWS office channel",
                )
                log.info("Created #%s in %s", target_name, guild.name)
            else:
                updates = {}
                if channel.category_id != category.id:
                    updates["category"] = category
                topic = f"NWS alerts issued by {office_id} — {info['name']}"
                if channel.topic != topic:
                    updates["topic"] = topic
                if updates:
                    await channel.edit(**updates, reason="Update WFO channel configuration")


async def fetch_active_alerts(session: aiohttp.ClientSession) -> list[dict[str, Any]]:
    """Fetch the complete nationwide active-alert collection."""
    url = "https://api.weather.gov/alerts/active"
    async with session.get(url, headers={"User-Agent": NWS_USER_AGENT, "Accept": "application/geo+json"}) as response:
        response.raise_for_status()
        return (await response.json()).get("features", [])


async def ensure_office_channel(office_id: str) -> discord.TextChannel | None:
    """Find or create a channel for a newly encountered WFO sender."""
    target_name = channel_slug(office_id)
    channel = discord.utils.get(bot.get_all_channels(), name=target_name)
    if channel is not None:
        return channel
    info = OFFICES.get(office_id)
    if not info:
        return None
    for guild in bot.guilds:
        category = discord.utils.get(guild.categories, name=CATEGORY_NAME)
        if category is None:
            category = await guild.create_category(CATEGORY_NAME, reason="Nationwide WFO alert setup")
        try:
            channel = await guild.create_text_channel(
                target_name,
                category=category,
                topic=f"NWS alerts issued by {office_id} — {info['name']}",
                reason="Automatic channel creation for nationwide NWS office coverage",
            )
            log.info("Created nationwide WFO channel #%s for %s", channel.name, info["name"])
            return channel
        except discord.Forbidden:
            log.exception("Cannot create WFO channel for %s in %s", office_id, guild.name)
    return None


async def deliver_alert(feature: dict[str, Any]) -> None:
    props = feature.get("properties") or {}
    alert_id = str(feature.get("id") or props.get("id") or "")
    if not alert_id or was_posted(alert_id):
        return
    office_id = office_from_alert(props)
    if not office_id:
        log.warning("Unmapped NWS sender metadata=%r event=%r; not routing by affected state",
                    {key: props.get(key) for key in ("senderName", "sender", "issuingOffice")}, props.get("event"))
        return
    channel = await ensure_office_channel(office_id)
    if channel is None:
        log.warning("Missing Discord channel #%s for %s", channel_slug(office_id), office_id)
        return

    event = props.get("event") or "NWS Alert"
    description = props.get("headline") or props.get("description") or "No additional details supplied."
    if len(description) > 3900:
        description = description[:3897] + "..."
    color = discord.Color.red() if "warning" in event.casefold() else discord.Color.orange()
    embed = discord.Embed(title=f"{event} — {office_id}", description=description, color=color,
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
    timeout = aiohttp.ClientTimeout(total=45)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        try:
            for feature in await fetch_active_alerts(session):
                await deliver_alert(feature)
        except Exception:
            log.exception("Nationwide NWS active-alert polling failed")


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
            log.exception("Cannot create channels in %s. Grant Manage Channels permission.", guild.name)
        except Exception:
            log.exception("Automatic channel setup failed in %s", guild.name)
    if not poll_nws.is_running():
        poll_nws.start()


@bot.command(name="offices")
async def offices(ctx: commands.Context) -> None:
    lines = [f"`{code}` — {info['name']} → `#{channel_slug(code)}`" for code, info in OFFICES.items()]
    await ctx.reply("**Configured NWS offices**\\n" + "\\n".join(lines), mention_author=False)


if __name__ == "__main__":
    init_db()
    bot.run(DISCORD_TOKEN)
