import asyncio
import logging
import os
import re
import sqlite3
import xml.etree.ElementTree as ET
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
HWO_POLL_SECONDS = max(300, int(os.getenv("HWO_POLL_SECONDS", "600")))
HURRICANE_POLL_SECONDS = max(60, int(os.getenv("HURRICANE_POLL_SECONDS", "300")))
NWS_USER_AGENT = os.getenv("NWS_USER_AGENT", "CarolinaSevereWeatherAlertsHQ/0.1 (https://carolinasvrwxresearch.com)")
FACEBOOK_PAGE_ID = os.getenv("FACEBOOK_PAGE_ID", "").strip()
FACEBOOK_PAGE_ACCESS_TOKEN = os.getenv("FACEBOOK_PAGE_ACCESS_TOKEN", "").strip()
FACEBOOK_GRAPH_API_VERSION = os.getenv("FACEBOOK_GRAPH_API_VERSION", "v23.0").strip()
FACEBOOK_ALERTS_ENABLED = os.getenv("FACEBOOK_ALERTS_ENABLED", "false").strip().lower() == "true"
DATABASE_PATH = os.getenv("DATABASE_PATH", "data/alerts.sqlite3")
GIS_BASE = "https://mapservices.weather.noaa.gov/static/rest/services/nws_reference_maps/nws_reference_map/FeatureServer"
OFFICES: dict[str, dict[str, Any]] = {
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
OFFICE_STATES: dict[str, set[str]] = {}
STATE_NAMES = {
    "AL":"Alabama","AK":"Alaska","AZ":"Arizona","AR":"Arkansas","CA":"California","CO":"Colorado",
    "CT":"Connecticut","DE":"Delaware","FL":"Florida","GA":"Georgia","HI":"Hawaii","ID":"Idaho",
    "IL":"Illinois","IN":"Indiana","IA":"Iowa","KS":"Kansas","KY":"Kentucky","LA":"Louisiana",
    "ME":"Maine","MD":"Maryland","MA":"Massachusetts","MI":"Michigan","MN":"Minnesota",
    "MS":"Mississippi","MO":"Missouri","MT":"Montana","NE":"Nebraska","NV":"Nevada",
    "NH":"New Hampshire","NJ":"New Jersey","NM":"New Mexico","NY":"New York","NC":"North Carolina",
    "ND":"North Dakota","OH":"Ohio","OK":"Oklahoma","OR":"Oregon","PA":"Pennsylvania",
    "RI":"Rhode Island","SC":"South Carolina","SD":"South Dakota","TN":"Tennessee","TX":"Texas",
    "UT":"Utah","VT":"Vermont","VA":"Virginia","WA":"Washington","WV":"West Virginia",
    "WI":"Wisconsin","WY":"Wyoming","DC":"District of Columbia","PR":"Puerto Rico",
    "GU":"Guam","AS":"American Samoa","MP":"Northern Mariana Islands","VI":"U.S. Virgin Islands"
}
intents = discord.Intents.default()

class AlertBot(commands.Bot):
    async def setup_hook(self) -> None:
        # Register the command directly to the production server before the gateway READY event.
        guild = discord.Object(id=1582053040788340788)
        self.tree.copy_global_to(guild=guild)
        synced = await self.tree.sync(guild=guild)
        log.info("Registered %d application commands for guild %s during setup_hook", len(synced), guild.id)

bot = AlertBot(command_prefix="!", intents=intents)
setup_lock = asyncio.Lock()
TSUNAMI_FEEDS = {
    "NTWC": {"name": "National Tsunami Warning Center", "url": "https://www.tsunami.gov/events/xml/PAAQAtom.xml", "channel": "ntwc-alerts"},
    "PTWC": {"name": "Pacific Tsunami Warning Center", "url": "https://www.tsunami.gov/events/xml/PHEBAtom.xml", "channel": "ptwc-alerts"},
}
ATOM_NS = {"atom": "http://www.w3.org/2005/Atom"}

SPC_BASE = "https://mapservices.weather.noaa.gov/vector/rest/services/outlooks/SPC_wx_outlks/FeatureServer"
SPC_CHANNEL = "spc-outlooks"
SPC_MCD_CHANNEL = "spc-mesoscale-discussions"
SPC_POLL_SECONDS = max(300, int(os.getenv("SPC_POLL_SECONDS", "900")))
SPC_MCD_POLL_SECONDS = max(60, int(os.getenv("SPC_MCD_POLL_SECONDS", "180")))
SPC_MCD_FEED = "https://www.spc.noaa.gov/products/spcmdrss.xml"
SPC_LAYERS = {
    "Day 1": [(1, "Categorical"), (3, "Tornado probability"), (5, "Hail probability"), (7, "Wind probability")],
    "Day 2": [(9, "Categorical"), (11, "Tornado probability"), (13, "Hail probability"), (15, "Wind probability")],
    "Day 3": [(17, "Categorical"), (19, "Severe probability")],
    "Day 4": [(21, "Severe probability")], "Day 5": [(22, "Severe probability")],
    "Day 6": [(23, "Severe probability")], "Day 7": [(24, "Severe probability")],
    "Day 8": [(25, "Severe probability")],
}
# Major U.S. population centers used to identify cities inside SPC risk polygons.
SPC_CITIES = {
    "Seattle": (-122.3321,47.6062), "Portland": (-122.6765,45.5231), "San Francisco": (-122.4194,37.7749),
    "Los Angeles": (-118.2437,34.0522), "San Diego": (-117.1611,32.7157), "Las Vegas": (-115.1398,36.1699),
    "Phoenix": (-112.0740,33.4484), "Denver": (-104.9903,39.7392), "Salt Lake City": (-111.8910,40.7608),
    "Dallas": (-96.7970,32.7767), "Houston": (-95.3698,29.7604), "Austin": (-97.7431,30.2672),
    "San Antonio": (-98.4936,29.4241), "Oklahoma City": (-97.5164,35.4676), "Kansas City": (-94.5786,39.0997),
    "Omaha": (-95.9980,41.2565), "Minneapolis": (-93.2650,44.9778), "Des Moines": (-93.6091,41.5868),
    "St. Louis": (-90.1994,38.6270), "Chicago": (-87.6298,41.8781), "Milwaukee": (-87.9065,43.0389),
    "Memphis": (-89.4012,35.1495), "Nashville": (-86.7816,36.1627), "New Orleans": (-90.0715,29.9511),
    "Birmingham": (-86.8025,33.5207), "Atlanta": (-84.3880,33.7490), "Charlotte": (-80.8431,35.2271),
    "Raleigh": (-78.6382,35.7796), "Greensboro": (-79.7910,36.0726), "Wilmington": (-77.9447,34.2257),
    "Charleston": (-79.9311,32.7765), "Columbia": (-81.0348,34.0007), "Savannah": (-81.0998,32.0835),
    "Jacksonville": (-81.6557,30.3322), "Tampa": (-82.4572,27.9506), "Orlando": (-81.3792,28.5383),
    "Miami": (-80.1918,25.7617), "Louisville": (-85.7585,38.2527), "Indianapolis": (-86.1581,39.7684),
    "Cincinnati": (-84.5120,39.1031), "Columbus": (-82.9988,39.9612), "Cleveland": (-81.6944,41.4993),
    "Detroit": (-83.0458,42.3314), "Pittsburgh": (-80.0000,40.4406), "Buffalo": (-78.8784,42.8864),
    "Washington, DC": (-77.0369,38.9072), "Baltimore": (-76.6122,39.2904), "Richmond": (-77.4360,37.5407),
    "Norfolk": (-76.2859,36.8508), "Philadelphia": (-75.1652,39.9526), "New York City": (-74.0060,40.7128),
    "Boston": (-71.0589,42.3601),
}
HURRICANE_FEEDS = {
    "NHC": {"name": "National Hurricane Center", "channel": "nhc-bulletins",
            "feeds": [("Atlantic Basin", "https://www.nhc.noaa.gov/index-at.xml"),
                      ("Eastern Pacific Basin", "https://www.nhc.noaa.gov/index-ep.xml")]},
    "CPHC": {"name": "Central Pacific Hurricane Center", "channel": "cphc-bulletins",
             "feeds": [("Central Pacific Basin", "https://www.nhc.noaa.gov/index-cp.xml")]},
}


def init_db() -> None:
    os.makedirs(os.path.dirname(DATABASE_PATH) or ".", exist_ok=True)
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS posted_alerts (
            alert_id TEXT PRIMARY KEY, office_id TEXT NOT NULL, status TEXT NOT NULL, last_seen TEXT NOT NULL
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS facebook_posts (
            alert_id TEXT PRIMARY KEY, facebook_post_id TEXT NOT NULL, posted_at TEXT NOT NULL
        )""")


async def gis_features(session: aiohttp.ClientSession, layer: int, fields: str) -> list[dict[str, Any]]:
    url = f"{GIS_BASE}/{layer}/query"
    features: list[dict[str, Any]] = []
    offset = 0
    while True:
        params = {
            "where": "1=1", "outFields": fields, "returnGeometry": "false",
            "resultRecordCount": "2000", "resultOffset": str(offset), "f": "json"
        }
        async with session.get(url, params=params) as response:
            response.raise_for_status()
            payload = await response.json()
        batch = payload.get("features", [])
        features.extend(item.get("attributes", {}) for item in batch)
        if not payload.get("exceededTransferLimit") and len(batch) < 2000:
            break
        if not batch:
            break
        offset += len(batch)
    return features


async def load_nws_coverage(session: aiohttp.ClientSession) -> None:
    """Build WFO-to-state coverage using NOAA three-letter WFO/CWA fields."""
    # Layer 1 exposes wfo as the three-letter office code (e.g. RAH).
    # fullstaid is a separate GIS identifier, not a safe VTEC routing key.
    office_rows = await gis_features(session, 1, "cwa,wfo,fullstaid,citystate,city,state,st")
    zone_rows = await gis_features(session, 8, "state,cwa")
    cwa_to_office: dict[str, str] = {}
    OFFICE_STATES.clear()
    loaded = 0
    for row in office_rows:
        cwa = str(row.get("cwa") or "").strip().upper()
        wfo = str(row.get("wfo") or "").strip().upper()
        fullstaid = str(row.get("fullstaid") or "").strip().upper()
        # Prefer the authoritative three-letter WFO field; normalize fallback.
        office_id = ("K" + wfo) if re.fullmatch(r"[A-Z]{3}", wfo) else (
            fullstaid if re.fullmatch(r"K[A-Z]{3}", fullstaid) else
            ("K" + fullstaid if re.fullmatch(r"[A-Z]{3}", fullstaid) else "")
        )
        if not office_id:
            continue
        name = str(row.get("citystate") or row.get("city") or office_id).strip()
        city_alias = str(row.get("city") or "").strip().casefold()
        OFFICES[office_id] = {"name": name, "aliases": [city_alias] if city_alias else []}
        if cwa:
            cwa_to_office[cwa[:3]] = office_id
        if wfo:
            cwa_to_office[wfo] = office_id
        home_state = str(row.get("st") or "").strip().upper()
        if home_state not in STATE_NAMES:
            state_name = str(row.get("state") or "").strip().casefold()
            home_state = next((code for code, label in STATE_NAMES.items()
                               if label.casefold() == state_name), "")
        if home_state in STATE_NAMES:
            OFFICE_STATES.setdefault(office_id, set()).add(home_state)
        loaded += 1
    for row in zone_rows:
        cwa = str(row.get("cwa") or "").strip().upper()[:3]
        state = str(row.get("state") or "").strip().upper()
        office_id = cwa_to_office.get(cwa)
        if office_id and state in STATE_NAMES:
            OFFICE_STATES.setdefault(office_id, set()).add(state)
    category_count = len({state for states in OFFICE_STATES.values() for state in states})
    log.info("Loaded NOAA coverage: office rows=%d; WFOs=%d; state/territory categories=%d; sample keys=%r",
             loaded, len(OFFICE_STATES), category_count, sorted(OFFICE_STATES)[:12])
    if not OFFICE_STATES:
        raise RuntimeError("NOAA GIS coverage returned no usable WFO-to-state mappings")

def office_from_alert(props: dict[str, Any]) -> str | None:
    """Resolve the issuing WFO from NWS sender metadata, VTEC, or UGC zone IDs."""
    sender = " ".join(str(v) for v in (
        props.get("senderName"), props.get("sender"), props.get("issuingOffice"),
        props.get("office"), props.get("source")
    ) if v)
    folded = sender.casefold()

    # Prefer explicit four-character WFO IDs in sender metadata.
    for office_id in OFFICES:
        if re.search(rf"(?<![A-Z0-9]){re.escape(office_id)}(?![A-Z0-9])", sender.upper()):
            return office_id

    # VTEC strings identify the issuing office (e.g. /O.NEW.KRAH.TO.W.0001...).
    parameters = props.get("parameters") or {}
    vtec_values = parameters.get("VTEC") or parameters.get("vtec") or []
    if isinstance(vtec_values, str):
        vtec_values = [vtec_values]
    for value in vtec_values:
        for candidate in re.findall(r"(?<![A-Z0-9])([A-Z][A-Z0-9]{3})(?=\.)", str(value).upper()):
            # VTEC can use P-prefixed four-character identifiers (e.g. PAJK).
            # Normalize those to the K-prefixed three-letter CWA key used by
            # the bot's NOAA coverage map, while preserving exact matches.
            normalized_candidates = [candidate]
            if len(candidate) == 4:
                # GIS fullstaid values may be either the bare three-letter CWA
                # or a prefixed identifier; normalize all VTEC office tokens
                # to the bot's canonical K+CWA key as a fallback.
                normalized_candidates.extend([candidate[-3:], "K" + candidate[-3:]])
            for normalized in normalized_candidates:
                if normalized in OFFICES:
                    return normalized

    # UGC zone/county identifiers begin with the two-character state FIPS,
    # not a WFO. Do not guess an office from state alone.

    for office_id, info in OFFICES.items():
        if any(alias and alias in folded for alias in info.get("aliases", [])):
            return office_id
    log.warning("Unmapped NWS alert event=%r sender=%r VTEC=%r parameters_keys=%r",
                props.get("event"), sender, vtec_values, sorted(parameters.keys()) if isinstance(parameters, dict) else [])
    return None


def channel_slug(office_id: str) -> str:
    label = str(OFFICES.get(office_id, {}).get("name") or office_id)
    slug = re.sub(r"[^a-z0-9]+", "-", label.casefold()).strip("-")
    return f"wfo-{slug or office_id.lower()}"[:100]


def iso(value: str | None) -> str:
    if not value:
        return "Not specified"
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    except ValueError:
        return value


def was_posted(alert_id: str) -> bool:
    with sqlite3.connect(DATABASE_PATH) as db:
        return db.execute("SELECT 1 FROM posted_alerts WHERE alert_id=?", (alert_id,)).fetchone() is not None


def mark_posted(alert_id: str, office_id: str, status: str) -> None:
    with sqlite3.connect(DATABASE_PATH) as db:
        db.execute("""INSERT INTO posted_alerts(alert_id,office_id,status,last_seen) VALUES(?,?,?,?)
          ON CONFLICT(alert_id) DO UPDATE SET status=excluded.status,last_seen=excluded.last_seen""",
          (alert_id, office_id, status, datetime.now(timezone.utc).isoformat()))


async def make_bot_can_post(channel: discord.TextChannel) -> None:
    """Grant posting access through the bot's dedicated Discord role overwrite.

    @everyone remains read-only. A role overwrite is used instead of relying
    solely on a member overwrite so Discord's role/channel permission
    resolution consistently grants Send Messages and Embed Links.
    """
    bot_member = channel.guild.me
    if bot_member is None:
        raise RuntimeError("Bot member is unavailable for this guild")

    # Prefer the bot's integration-managed role; otherwise use its highest
    # non-everyone role. Do not grant posting to unrelated member roles.
    bot_roles = [role for role in bot_member.roles
                 if role != channel.guild.default_role and role.managed]
    if not bot_roles and bot_member.top_role != channel.guild.default_role:
        bot_roles = [bot_member.top_role]
    # Some Discord applications have no separate managed bot role. A
    # member-specific overwrite is still valid and is sufficient to grant
    # this bot posting access without granting it to ordinary members.
    for role in bot_roles:
        overwrite = channel.overwrites_for(role)
        overwrite.view_channel = True
        overwrite.read_message_history = True
        overwrite.send_messages = True
        overwrite.embed_links = True
        await channel.set_permissions(
            role,
            overwrite=overwrite,
            reason="Allow the dedicated alert-bot role to publish official feed embeds; members remain read-only",
        )

    # Discord applies a member-specific overwrite after role overwrites.
    # Clear any stale member-level deny and explicitly allow the bot itself.
    member_overwrite = channel.overwrites_for(bot_member)
    member_overwrite.view_channel = True
    member_overwrite.read_message_history = True
    member_overwrite.send_messages = True
    member_overwrite.embed_links = True
    await channel.set_permissions(
        bot_member,
        overwrite=member_overwrite,
        reason="Override stale bot-member channel denies while preserving @everyone read-only access",
    )

    effective = channel.permissions_for(bot_member)
    if not (effective.view_channel and effective.read_message_history
            and effective.send_messages and effective.embed_links):
        raise RuntimeError(
            "Bot role overwrite did not produce required effective permissions: "
            f"view={effective.view_channel}, history={effective.read_message_history}, "
            f"send={effective.send_messages}, embeds={effective.embed_links}"
        )


async def make_alert_channel_read_only(channel: discord.TextChannel) -> None:
    """Allow everyone to view alerts while preventing member posts and reactions."""
    guild = channel.guild
    overwrite = channel.overwrites_for(guild.default_role)
    overwrite.view_channel = True
    overwrite.read_message_history = True
    overwrite.send_messages = False
    overwrite.send_messages_in_threads = False
    overwrite.create_public_threads = False
    overwrite.create_private_threads = False
    overwrite.add_reactions = False
    await channel.set_permissions(
        guild.default_role,
        overwrite=overwrite,
        reason="Keep official alert channels read-only for members",
    )


async def ensure_server_layout(guild: discord.Guild) -> None:
    """Create state categories and a copy of each WFO channel in every served state."""
    async with setup_lock:
        for office_id, states in OFFICE_STATES.items():
            for state in sorted(states):
                category_name = STATE_NAMES[state].upper()
                category = discord.utils.get(guild.categories, name=category_name)
                if category is None:
                    category = await guild.create_category(category_name, reason="Organize NWS offices by official forecast coverage")
                    log.info("Created state category %s", category_name)
                target = channel_slug(office_id)
                channel = next((c for c in guild.text_channels if c.name == target and c.category_id == category.id), None)
                if channel is None:
                    # Reuse and rename the old ID-only channel once, then create state-specific copies.
                    legacy = discord.utils.get(guild.text_channels, name=office_id.lower())
                    if legacy:
                        try:
                            await legacy.edit(name=target, category=category,
                                topic=f"NWS alerts issued by {office_id} — {OFFICES[office_id]['name']}",
                                reason="Convert existing WFO channel into state-organized channel")
                            channel = legacy
                        except discord.NotFound:
                            legacy = None
                    if not legacy:
                        channel = await guild.create_text_channel(
                            target, category=category,
                            topic=f"NWS alerts issued by {office_id} — {OFFICES[office_id]['name']}",
                            reason=f"WFO coverage channel for {STATE_NAMES[state]}")
                    log.info("Ensured #%s under %s", target, category_name)
                if channel is not None:
                    try:
                        await make_alert_channel_read_only(channel)
                        await make_bot_can_post(channel)
                    except discord.Forbidden:
                        log.error("Missing permission to configure bot/member access for #%s under %s", target, category_name)
                    except discord.HTTPException:
                        log.exception("Could not configure bot/member access for #%s under %s", target, category_name)


async def ensure_tsunami_channels(guild: discord.Guild) -> None:
    """Provision NTWC and PTWC independently so one channel's ACL failure cannot block the other."""
    category_name = "TSUNAMI WARNING CENTERS"
    category = discord.utils.get(guild.categories, name=category_name)
    if category is None:
        category = await guild.create_category(category_name, reason="Official NOAA tsunami center alerts")
        log.info("Created category %s", category_name)

    # Configure category visibility separately. Channel creation must still proceed
    # if an existing category overwrite cannot be edited.
    try:
        category_overwrite = category.overwrites_for(guild.default_role)
        category_overwrite.view_channel = True
        category_overwrite.read_message_history = True
        category_overwrite.send_messages = False
        category_overwrite.send_messages_in_threads = False
        category_overwrite.create_public_threads = False
        category_overwrite.create_private_threads = False
        category_overwrite.add_reactions = False
        await category.set_permissions(
            guild.default_role,
            overwrite=category_overwrite,
            reason="Keep tsunami alert category read-only for members",
        )
    except discord.Forbidden:
        log.exception("Cannot update @everyone permissions on %s; continuing with channel provisioning", category_name)

    for center_id, config in TSUNAMI_FEEDS.items():
        channel_name = config["channel"]
        try:
            channel = discord.utils.get(guild.text_channels, name=channel_name)
            if channel is None:
                channel = await guild.create_text_channel(
                    channel_name, category=category,
                    topic=f"Official {config['name']} messages from Tsunami.gov. Follow local emergency instructions.",
                    reason=f"Official {config['name']} alert channel")
                log.info("Created #%s for %s", channel_name, center_id)
            elif channel.category_id != category.id:
                await channel.edit(category=category, reason="Organize tsunami center alert channels")

            try:
                await make_alert_channel_read_only(channel)
                log.info("Configured member read-only permissions for #%s", channel_name)
            except discord.Forbidden:
                log.exception("Cannot apply read-only @everyone overwrite to #%s", channel_name)

            # This member-specific overwrite is optional. A denied overwrite must
            # not prevent creation/configuration of the other center's channel.
            try:
                await make_bot_can_post(channel)
                log.info("Configured bot-specific posting access for #%s", channel_name)
            except discord.Forbidden as exc:
                member = guild.me
                effective = channel.permissions_for(member) if member else None
                guild_perms = member.guild_permissions if member else None
                log.exception(
                    "BOT_OVERWRITE_FORBIDDEN channel=#%s center=%s error=%r "
                    "guild_manage_channels=%s guild_manage_roles=%s guild_administrator=%s "
                    "bot_roles=%s effective_view=%s effective_send=%s effective_embed=%s "
                    "category_id=%s channel_overwrites=%s category_overwrites=%s",
                    channel_name, center_id, exc,
                    getattr(guild_perms, "manage_channels", None),
                    getattr(guild_perms, "manage_roles", None),
                    getattr(guild_perms, "administrator", None),
                    [f"{r.name}:{r.id}:managed={r.managed}" for r in (member.roles if member else [])],
                    getattr(effective, "view_channel", None),
                    getattr(effective, "send_messages", None),
                    getattr(effective, "embed_links", None),
                    channel.category_id,
                    [(target.name, str(overwrite)) for target, overwrite in channel.overwrites.items()],
                    [(target.name, str(overwrite)) for target, overwrite in channel.category.overwrites.items()] if channel.category else [],
                )
        except discord.Forbidden:
            log.exception("Discord denied creation or organization of #%s; continuing to the next tsunami center", channel_name)
        except discord.HTTPException:
            log.exception("Discord HTTP error while provisioning #%s; continuing to the next tsunami center", channel_name)



async def ensure_hurricane_channels(guild: discord.Guild) -> None:
    category_name = "HURRICANE CENTERS"
    category = discord.utils.get(guild.categories, name=category_name)
    if category is None:
        category = await guild.create_category(category_name, reason="Official NOAA hurricane center bulletins")
    everyone = category.overwrites_for(guild.default_role)
    everyone.view_channel = True
    everyone.read_message_history = True
    everyone.send_messages = False
    everyone.send_messages_in_threads = False
    everyone.create_public_threads = False
    everyone.create_private_threads = False
    everyone.add_reactions = False
    await category.set_permissions(guild.default_role, overwrite=everyone, reason="Read-only hurricane bulletin category")
    for center_id, config in HURRICANE_FEEDS.items():
        name = config["channel"]
        channel = discord.utils.get(guild.text_channels, name=name)
        if channel is None:
            channel = await guild.create_text_channel(name, category=category,
                topic=f"Official {config['name']} RSS bulletins. Follow official instructions.",
                reason=f"Official {config['name']} bulletin channel")
        elif channel.category_id != category.id:
            await channel.edit(category=category, reason="Organize hurricane center bulletin channels")
        await make_alert_channel_read_only(channel)
        await make_bot_can_post(channel)
        log.info("Configured hurricane bulletin channel #%s", name)


def xml_child_text(parent: ET.Element, name: str) -> str:
    for node in parent.iter():
        if node.tag.rsplit("}", 1)[-1].casefold() == name.casefold():
            return " ".join("".join(node.itertext()).split())
    return ""


async def fetch_hurricane_feed(session: aiohttp.ClientSession, url: str) -> list[dict[str, str]]:
    headers = {"User-Agent": NWS_USER_AGENT, "Accept": "application/rss+xml, application/atom+xml, application/xml"}
    async with session.get(url, headers=headers) as response:
        response.raise_for_status()
        raw = await response.text()
    root = ET.fromstring(raw)
    nodes = [node for node in root.iter() if node.tag.rsplit("}", 1)[-1].casefold() in ("item", "entry")]
    results = []
    for node in nodes:
        link = ""
        for child in node:
            if child.tag.rsplit("}", 1)[-1].casefold() == "link":
                link = child.get("href") or " ".join("".join(child.itertext()).split())
                if link:
                    break
        title = xml_child_text(node, "title") or "Hurricane Center Bulletin"
        summary = xml_child_text(node, "description") or xml_child_text(node, "summary") or xml_child_text(node, "content")
        entry_id = xml_child_text(node, "guid") or xml_child_text(node, "id") or link or title
        updated = xml_child_text(node, "pubDate") or xml_child_text(node, "updated") or xml_child_text(node, "published")
        results.append({"id": entry_id, "title": title, "summary": summary, "updated": updated, "url": link})
    return results


async def deliver_hurricane_bulletin(center_id: str, basin: str, entry: dict[str, str]) -> None:
    alert_id = f"hurricane:{center_id}:{basin}:{entry.get('id') or entry.get('url')}"
    if alert_id.endswith(":") or was_posted(alert_id):
        return
    config = HURRICANE_FEEDS[center_id]
    channels = [ch for guild in bot.guilds for ch in guild.text_channels if ch.name == config["channel"]]
    if not channels:
        log.warning("No Discord channel found for hurricane center %s", center_id)
        return
    description = entry.get("summary") or "Open the official bulletin for details."
    if len(description) > 3900:
        description = description[:3897] + "..."
    title = entry.get("title") or f"{config['name']} Bulletin"
    embed = discord.Embed(title=title[:256], description=description,
        color=discord.Color.red() if any(word in title.casefold() for word in ("warning", "watch", "hurricane", "tropical storm")) else discord.Color.blue(),
        url=entry.get("url") or None)
    embed.add_field(name="Issuing Center", value=config["name"], inline=False)
    embed.add_field(name="Basin", value=basin, inline=True)
    if entry.get("updated"):
        embed.add_field(name="Bulletin Time", value=entry["updated"][:100], inline=True)
    embed.set_footer(text="Official NOAA/NWS hurricane center RSS • Follow official instructions")
    delivered = 0
    for channel in channels:
        try:
            await channel.send(embed=embed)
            delivered += 1
        except discord.Forbidden:
            log.exception("Cannot post hurricane bulletin in #%s", channel.name)
    if delivered:
        mark_posted(alert_id, center_id, "Hurricane Center Bulletin")
        log.info("Posted %s bulletin to %d channel(s): %s", center_id, delivered, title)


@tasks.loop(seconds=HURRICANE_POLL_SECONDS)
async def poll_hurricane_centers() -> None:
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        for center_id, config in HURRICANE_FEEDS.items():
            for basin, url in config["feeds"]:
                try:
                    entries = await fetch_hurricane_feed(session, url)
                    log.info("%s %s feed returned %d bulletins", center_id, basin, len(entries))
                    for entry in entries:
                        await deliver_hurricane_bulletin(center_id, basin, entry)
                except Exception:
                    log.exception("Hurricane bulletin polling failed for %s (%s)", center_id, basin)


@poll_hurricane_centers.before_loop
async def before_hurricane_poll() -> None:
    await bot.wait_until_ready()



def point_in_ring(lon: float, lat: float, ring: list[list[float]]) -> bool:
    inside = False
    if len(ring) < 3:
        return False
    j = len(ring) - 1
    for i, point in enumerate(ring):
        xi, yi = point[0], point[1]
        xj, yj = ring[j][0], ring[j][1]
        if ((yi > lat) != (yj > lat)) and lon < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi:
            inside = not inside
        j = i
    return inside


def geometry_contains_city(geometry: dict[str, Any], lon: float, lat: float) -> bool:
    rings = geometry.get("rings") or []
    return any(point_in_ring(lon, lat, ring) for ring in rings)


async def ensure_spc_channel(guild: discord.Guild) -> None:
    """Configure SPC category permissions and create missing feed channels.

    Do not move or resynchronize the pre-existing outlook channel here: Discord
    can reject edits to an existing channel even when the bot can create new
    channels. The MCD channel is created under the category and inherits its
    read-only/member and bot-publishing overwrites.
    """
    category = discord.utils.get(guild.categories, name="STORM PREDICTION CENTER")
    if category is None:
        category = await guild.create_category(
            "STORM PREDICTION CENTER",
            reason="Official NOAA SPC convective outlooks",
        )

    everyone = category.overwrites_for(guild.default_role)
    everyone.view_channel = True
    everyone.read_message_history = True
    everyone.send_messages = False
    everyone.send_messages_in_threads = False
    everyone.create_public_threads = False
    everyone.create_private_threads = False
    everyone.add_reactions = False
    await category.set_permissions(
        guild.default_role,
        overwrite=everyone,
        reason="Read-only SPC outlook category",
    )

    bot_member = guild.me
    if bot_member is None:
        raise RuntimeError("Bot member is unavailable for SPC channel setup")
    bot_overwrite = category.overwrites_for(bot_member)
    bot_overwrite.view_channel = True
    bot_overwrite.read_message_history = True
    bot_overwrite.send_messages = True
    bot_overwrite.embed_links = True
    await category.set_permissions(
        bot_member,
        overwrite=bot_overwrite,
        reason="Allow SPC alert bot to publish while members remain read-only",
    )

    outlook_channel = discord.utils.get(guild.text_channels, name=SPC_CHANNEL)
    if outlook_channel is None:
        outlook_channel = await guild.create_text_channel(
            SPC_CHANNEL,
            category=category,
            sync_permissions=True,
            topic="Official Storm Prediction Center Day 1–8 convective outlooks and probabilities; supplemental information only.",
            reason="Official SPC convective outlook feed",
        )
        log.info("Created SPC outlook channel #%s", SPC_CHANNEL)
    else:
        log.info(
            "Leaving existing #%s channel settings unchanged (category_id=%s, permissions_synced=%s)",
            SPC_CHANNEL, outlook_channel.category_id, outlook_channel.permissions_synced,
        )

    mcd_channel = discord.utils.get(guild.text_channels, name=SPC_MCD_CHANNEL)
    if mcd_channel is None:
        mcd_channel = await guild.create_text_channel(
            SPC_MCD_CHANNEL,
            category=category,
            sync_permissions=True,
            topic="Official NOAA/NWS Storm Prediction Center Mesoscale Discussions (MCDs), including severe-weather watch-potential discussions.",
            reason="Official SPC mesoscale discussion feed",
        )
        log.info("Created SPC mesoscale discussion channel #%s", SPC_MCD_CHANNEL)
    else:
        log.info(
            "Found existing SPC mesoscale channel #%s (category_id=%s, permissions_synced=%s)",
            SPC_MCD_CHANNEL, mcd_channel.category_id, mcd_channel.permissions_synced,
        )

    log.info(
        "SPC feed channels available: #%s and #%s",
        SPC_CHANNEL, SPC_MCD_CHANNEL,
    )


async def fetch_spc_layer(session: aiohttp.ClientSession, layer_id: int) -> list[dict[str, Any]]:
    url = f"{SPC_BASE}/{layer_id}/query"
    params = {"where": "1=1", "outFields": "*", "returnGeometry": "true",
              "outSR": "4326", "f": "json", "resultRecordCount": "2000"}
    async with session.get(url, params=params, headers={"User-Agent": NWS_USER_AGENT}) as response:
        response.raise_for_status()
        payload = await response.json()
    if payload.get("error"):
        raise RuntimeError(f"SPC GIS layer {layer_id}: {payload['error']}")
    return payload.get("features", [])


def summarize_spc_features(features: list[dict[str, Any]]) -> tuple[list[str], list[str]]:
    cities: set[str] = set()
    labels: set[str] = set()
    for feature in features:
        attrs = feature.get("attributes") or {}
        for key, value in attrs.items():
            if value is not None and any(term in key.casefold() for term in ("label", "dn", "prob", "risk", "fill", "cat")):
                text_value = str(value).strip()
                if text_value and len(text_value) <= 80:
                    labels.add(text_value)
        geometry = feature.get("geometry") or {}
        for city, (lon, lat) in SPC_CITIES.items():
            if geometry_contains_city(geometry, lon, lat):
                cities.add(city)
    return sorted(labels), sorted(cities)


async def poll_spc_outlooks() -> None:
    timeout = aiohttp.ClientTimeout(total=90)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        for day, layer_specs in SPC_LAYERS.items():
            parts = []
            city_hits: set[str] = set()
            for layer_id, label in layer_specs:
                try:
                    features = await fetch_spc_layer(session, layer_id)
                    values, cities = summarize_spc_features(features)
                    city_hits.update(cities)
                    if features:
                        detail = ", ".join(values[:8]) if values else f"{len(features)} mapped risk area(s)"
                        parts.append(f"**{label}:** {detail}")
                    else:
                        parts.append(f"**{label}:** No risk polygons currently plotted.")
                except Exception:
                    log.exception("SPC outlook retrieval failed for %s layer %s", day, layer_id)
                    parts.append(f"**{label}:** Data temporarily unavailable.")
            if not parts:
                continue
            city_text = ", ".join(sorted(city_hits)) if city_hits else "No listed major-city coordinates fall inside the plotted risk polygons."
            signature = f"spc:{day}:" + "|".join(parts) + ":" + city_text
            if was_posted(signature):
                continue
            embed = discord.Embed(
                title=f"SPC {day} Convective Outlook",
                description="\n".join(parts)[:3900],
                color=discord.Color.orange(),
                url="https://www.spc.noaa.gov/products/outlook/",
                timestamp=datetime.now(timezone.utc),
            )
            embed.add_field(name="Major cities inside outlook risk areas", value=city_text[:1024], inline=False)
            embed.set_footer(text="Source: NOAA/NWS Storm Prediction Center GIS • Outlook probabilities are forecast probabilities, not guarantees.")
            channels = [c for guild in bot.guilds for c in guild.text_channels if c.name == SPC_CHANNEL]
            delivered = 0
            for channel in channels:
                try:
                    await channel.send(embed=embed)
                    delivered += 1
                except discord.Forbidden:
                    log.exception("Cannot post SPC outlook in #%s", channel.name)
            if delivered:
                mark_posted(signature, "SPC", day)
                log.info("Posted SPC %s outlook to %d channel(s); cities=%s", day, delivered, city_text)


async def poll_spc_mesoscale_discussions() -> None:
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        try:
            entries = await fetch_hurricane_feed(session, SPC_MCD_FEED)
            log.info("SPC mesoscale discussion feed returned %d entries", len(entries))
            channels = [ch for guild in bot.guilds for ch in guild.text_channels if ch.name == SPC_MCD_CHANNEL]
            if not channels:
                log.warning("No Discord channel found for SPC mesoscale discussions")
                return
            for entry in entries:
                entry_id = entry.get("id") or entry.get("url") or entry.get("title")
                alert_id = f"spc-mcd:{entry_id}"
                if not entry_id or was_posted(alert_id):
                    continue
                title = entry.get("title") or "SPC Mesoscale Discussion"
                summary = entry.get("summary") or "Open the official SPC discussion for the full text and affected area."
                summary = summary[:3900] + ("..." if len(summary) > 3900 else "")
                embed = discord.Embed(
                    title=title[:256], description=summary,
                    color=discord.Color.orange(), url=entry.get("url") or "https://www.spc.noaa.gov/products/md/",
                    timestamp=datetime.now(timezone.utc))
                if entry.get("updated"):
                    embed.add_field(name="Issued / Updated", value=entry["updated"][:100], inline=False)
                embed.add_field(name="Official source", value="[SPC Mesoscale Discussions](https://www.spc.noaa.gov/products/md/)", inline=False)
                embed.set_footer(text="NOAA/NWS Storm Prediction Center • Mesoscale Discussion; not a watch or warning")
                delivered = 0
                for channel in channels:
                    try:
                        await channel.send(embed=embed)
                        delivered += 1
                    except discord.Forbidden:
                        log.exception("Cannot post SPC mesoscale discussion in #%s", channel.name)
                if delivered:
                    mark_posted(alert_id, "SPC", "Mesoscale Discussion")
                    log.info("Posted SPC mesoscale discussion to %d channel(s): %s", delivered, title)
        except Exception:
            log.exception("SPC mesoscale discussion polling failed")


@tasks.loop(seconds=SPC_MCD_POLL_SECONDS)
async def poll_spc_mcd() -> None:
    await poll_spc_mesoscale_discussions()


@poll_spc_mcd.before_loop
async def before_spc_mcd_poll() -> None:
    await bot.wait_until_ready()


@tasks.loop(seconds=SPC_POLL_SECONDS)
async def poll_spc() -> None:
    await poll_spc_outlooks()


@poll_spc.before_loop
async def before_spc_poll() -> None:
    await bot.wait_until_ready()


def atom_text(entry: ET.Element, tag: str) -> str:
    node = entry.find(f"atom:{tag}", ATOM_NS)
    return " ".join("".join(node.itertext()).split()) if node is not None else ""


async def fetch_tsunami_feed(session: aiohttp.ClientSession, url: str) -> list[dict[str, str]]:
    """Fetch the official Atom feed, falling back to the center's official CAP-TSU document."""
    headers = {
        "User-Agent": NWS_USER_AGENT,
        "Accept": "application/atom+xml, application/cap+xml, application/xml, text/xml",
    }
    async with session.get(url, headers=headers) as response:
        response.raise_for_status()
        raw = await response.text()
    root = ET.fromstring(raw)

    # Normal Atom syndication feed.
    atom_entries = root.findall("atom:entry", ATOM_NS)
    if atom_entries:
        entries: list[dict[str, str]] = []
        for entry in atom_entries:
            links = entry.findall("atom:link", ATOM_NS)
            href = next((item.get("href", "") for item in links
                         if item.get("rel", "alternate") == "alternate"), "")
            entries.append({
                "id": atom_text(entry, "id") or href,
                "title": atom_text(entry, "title") or "Tsunami Center Message",
                "summary": atom_text(entry, "summary") or atom_text(entry, "content"),
                "updated": atom_text(entry, "updated") or atom_text(entry, "published"),
                "url": href,
            })
        return entries

    # tsunami.gov also publishes one current CAP-TSU XML document per center.
    def cap_text(parent: ET.Element, name: str) -> str:
        node = next((child for child in list(parent) if child.tag.rsplit("}", 1)[-1] == name), None)
        return "".join(node.itertext()).strip() if node is not None else ""

    if root.tag.rsplit("}", 1)[-1] != "alert":
        raise ValueError(f"Unsupported tsunami feed XML root: {root.tag}")
    info = next((child for child in list(root) if child.tag.rsplit("}", 1)[-1] == "info"), None)
    if info is None:
        return []
    event = cap_text(info, "event") or "Tsunami Center Message"
    headline = cap_text(info, "headline") or event
    description = cap_text(info, "description")
    instruction = cap_text(info, "instruction")
    area = next((child for child in list(info) if child.tag.rsplit("}", 1)[-1] == "area"), None)
    area_desc = cap_text(area, "areaDesc") if area is not None else ""
    summary = "\\n\\n".join(part for part in (description, instruction,
        f"Affected area: {area_desc}" if area_desc else "") if part)
    identifier = cap_text(root, "identifier") or cap_text(root, "sent")
    sent = cap_text(root, "sent")
    resources = [child for child in list(info) if child.tag.rsplit("}", 1)[-1] == "resource"]
    resource_uri = cap_text(resources[0], "uri") if resources else ""
    return [{
        "id": identifier,
        "title": headline,
        "summary": summary or "Open the official tsunami bulletin for details.",
        "updated": sent,
        "url": resource_uri or "https://www.tsunami.gov/",
    }]


async def deliver_tsunami_entry(center_id: str, entry: dict[str, str]) -> None:
    alert_id = f"tsunami:{center_id}:{entry.get('id') or entry.get('url')}"
    if alert_id.endswith(":") or was_posted(alert_id):
        return
    config = TSUNAMI_FEEDS[center_id]
    channels = [c for guild in bot.guilds for c in guild.text_channels if c.name == config["channel"]]
    if not channels:
        log.warning("No Discord channel found for tsunami center %s", center_id)
        return
    description = entry.get("summary") or "Open the official bulletin for details."
    if len(description) > 3900:
        description = description[:3897] + "..."
    title = entry.get("title") or f"{config['name']} Message"
    color = discord.Color.red() if any(word in title.casefold() for word in ("warning", "watch", "advisory")) else discord.Color.blue()
    embed = discord.Embed(title=title[:256], description=description, color=color, url=entry.get("url") or None)
    embed.add_field(name="Issuing Center", value=config["name"], inline=False)
    if entry.get("updated"):
        embed.add_field(name="Message Updated", value=entry["updated"][:100], inline=True)
    embed.set_footer(text="Official Tsunami.gov feed • Supplemental notification; follow official instructions")
    delivered = 0
    for channel in channels:
        try:
            await channel.send(embed=embed)
            delivered += 1
        except discord.Forbidden:
            log.exception("Cannot post tsunami message in #%s", channel.name)
    if delivered:
        mark_posted(alert_id, center_id, "Tsunami Center Message")
        log.info("Posted tsunami message from %s to %d channel(s): %s", center_id, delivered, title)


@tasks.loop(seconds=POLL_SECONDS)
async def poll_tsunami_centers() -> None:
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        for center_id, config in TSUNAMI_FEEDS.items():
            try:
                entries = await fetch_tsunami_feed(session, config["url"])
                log.info("%s tsunami feed returned %d messages", center_id, len(entries))
                for entry in entries:
                    await deliver_tsunami_entry(center_id, entry)
            except Exception:
                log.exception("Tsunami feed polling failed for %s", center_id)


@poll_tsunami_centers.before_loop
async def before_tsunami_poll() -> None:
    await bot.wait_until_ready()


async def fetch_latest_hwo(session: aiohttp.ClientSession, office_id: str) -> dict[str, Any] | None:
    """Fetch the latest Hazardous Weather Outlook text product for one NWS WFO."""
    location_id = office_id[1:] if office_id.startswith("K") and len(office_id) == 4 else office_id
    url = f"https://api.weather.gov/products/types/HWO/locations/{location_id}/latest"
    headers = {"User-Agent": NWS_USER_AGENT, "Accept": "application/geo+json, application/ld+json"}
    async with session.get(url, headers=headers) as response:
        if response.status == 404:
            return None
        response.raise_for_status()
        payload = await response.json()
    if isinstance(payload, list):
        return payload[0] if payload else None
    graph = payload.get("@graph")
    if isinstance(graph, list):
        return graph[0] if graph else None
    return payload if payload.get("productText") or payload.get("id") else None


async def deliver_hwo(product: dict[str, Any], fallback_office: str) -> int:
    """Publish a new full HWO product to every state copy of its issuing WFO."""
    product_id = str(product.get("id") or product.get("@id") or "")
    product_text = str(product.get("productText") or "").strip()
    if not product_id or not product_text:
        return 0
    issuing = str(product.get("issuingOffice") or fallback_office).upper()
    office_id = issuing if issuing in OFFICES else (f"K{issuing}" if f"K{issuing}" in OFFICES else fallback_office)
    dedupe_id = f"hwo:{product_id}"
    if was_posted(dedupe_id):
        return 0
    channels = await channels_for_office(office_id)
    if not channels:
        log.warning("No state-category channels found for HWO issuer %s", office_id)
        return 0

    issued = str(product.get("issuanceTime") or "Issuance time unavailable")
    title = f"Hazardous Weather Outlook — {office_id}"
    embed = discord.Embed(
        title=title,
        description=f"**Issued:** {issued}\n**Forecast Office:** {OFFICES.get(office_id, {}).get('name', office_id)}",
        color=discord.Color.orange(),
        url=str(product.get("@id") or f"https://api.weather.gov/products/{product_id}"),
    )
    embed.add_field(name="Official NWS Text Product", value="The complete outlook follows in the message below.", inline=False)
    embed.set_footer(text="National Weather Service • Hazardous Weather Outlook (HWO)")
    prefix = "**FULL NATIONAL WEATHER SERVICE HAZARDOUS WEATHER OUTLOOK**\n"
    remaining = product_text
    chunks: list[str] = []
    limit = 1850 - len(prefix)
    while remaining:
        if len(remaining) <= limit:
            chunks.append(remaining)
            break
        split_at = remaining.rfind("\n", 0, limit)
        if split_at < limit // 2:
            split_at = remaining.rfind(" ", 0, limit)
        if split_at < limit // 2:
            split_at = limit
        chunks.append(remaining[:split_at])
        remaining = remaining[split_at:].lstrip()
    total = len(chunks)
    messages = [prefix + (f"Part {i}/{total}\n" if total > 1 else "") + chunk
                for i, chunk in enumerate(chunks, start=1)]
    delivered = 0
    for channel in channels:
        try:
            await channel.send(embed=embed)
            for message in messages:
                await channel.send(message)
            delivered += 1
        except discord.Forbidden:
            log.exception("Cannot post HWO in #%s", channel.name)
    if delivered:
        mark_posted(dedupe_id, office_id, "Hazardous Weather Outlook")
        log.info("Posted new HWO from %s to %d state channel copies: %s", office_id, delivered, product_id)
    return delivered


@tasks.loop(seconds=HWO_POLL_SECONDS)
async def poll_hazardous_weather_outlooks() -> None:
    timeout = aiohttp.ClientTimeout(total=90)
    headers = {"User-Agent": NWS_USER_AGENT, "Accept": "application/geo+json, application/ld+json"}
    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
        offices = sorted(OFFICE_STATES)
        semaphore = asyncio.Semaphore(8)

        hwo_failures: dict[int, int] = {}
        async def process_office(office_id: str) -> tuple[int, int]:
            async with semaphore:
                try:
                    product = await fetch_latest_hwo(session, office_id)
                    if not product:
                        return 0, 0
                    delivered = await deliver_hwo(product, office_id)
                    return (1 if delivered else 0), delivered
                except aiohttp.ClientResponseError as exc:
                    hwo_failures[exc.status] = hwo_failures.get(exc.status, 0) + 1
                    return 0, 0
                except Exception as exc:
                    log.warning("HWO polling failed for %s: %s", office_id, exc)
                    return 0, 0

        results = await asyncio.gather(*(process_office(office) for office in offices))
        new_products = sum(item[0] for item in results)
        channel_copies = sum(item[1] for item in results)
        log.info("HWO cycle checked %d WFOs; new products posted=%d; channel copies=%d; HTTP failures=%s",
                 len(offices), new_products, channel_copies, hwo_failures or "none")


@poll_hazardous_weather_outlooks.before_loop
async def before_hwo_poll() -> None:
    await bot.wait_until_ready()


async def fetch_active_alerts(session: aiohttp.ClientSession) -> list[dict[str, Any]]:
    url = "https://api.weather.gov/alerts/active"
    async with session.get(url, headers={"User-Agent": NWS_USER_AGENT, "Accept": "application/geo+json"}) as response:
        response.raise_for_status()
        return (await response.json()).get("features", [])


async def channels_for_office(office_id: str, guild: discord.Guild | None = None) -> list[discord.TextChannel]:
    target = channel_slug(office_id)
    state_categories = {STATE_NAMES[s].upper() for s in OFFICE_STATES.get(office_id, set())}
    source = guild.text_channels if guild is not None else bot.get_all_channels()
    return [c for c in source
            if isinstance(c, discord.TextChannel) and c.name == target
            and c.category and c.category.name in state_categories]


TARGET_FACEBOOK_STATES = {
    "VA": {"Virginia", "51"},
    "NC": {"North Carolina", "37"},
    "SC": {"South Carolina", "45"},
}


def alert_affects_facebook_states(props: dict[str, Any]) -> bool:
    """Match explicit state names, UGC zone IDs, or SAME/FIPS state prefixes."""
    area_desc = str(props.get("areaDesc") or "").casefold()
    if any(name.casefold() in area_desc for names in TARGET_FACEBOOK_STATES.values()
           for name in names if not name.isdigit()):
        return True

    geocode = props.get("geocode") or {}
    ugc_values = geocode.get("UGC") or []
    same_values = geocode.get("SAME") or []
    if isinstance(ugc_values, str):
        ugc_values = [ugc_values]
    if isinstance(same_values, str):
        same_values = [same_values]

    # NWS UGC identifiers begin with the two-letter state code (e.g. NCZ037).
    for value in ugc_values:
        code = str(value).strip().upper()
        if code.startswith(("VA", "NC", "SC")):
            return True

    # SAME/FIPS county identifiers begin with the two-digit state FIPS code:
    # Virginia=51, North Carolina=37, South Carolina=45.
    for value in same_values:
        digits = "".join(ch for ch in str(value) if ch.isdigit())
        if len(digits) >= 2 and digits[:2] in {"51", "37", "45"}:
            return True

    # affectedZones contains NWS zone URLs whose final segment is a UGC identifier.
    for value in props.get("affectedZones") or []:
        zone_id = str(value).rstrip("/").split("/")[-1].upper()
        if zone_id.startswith(("VA", "NC", "SC")):
            return True
    return False


async def post_facebook_alert(session: aiohttp.ClientSession, alert_id: str,
                              props: dict[str, Any], event: str) -> bool:
    if not FACEBOOK_ALERTS_ENABLED:
        return False
    if not FACEBOOK_PAGE_ID or not FACEBOOK_PAGE_ACCESS_TOKEN:
        log.error("Facebook alerts are enabled but FACEBOOK_PAGE_ID or FACEBOOK_PAGE_ACCESS_TOKEN is missing")
        return False
    # Reserve the alert ID atomically before calling Facebook. This prevents two
    # concurrent poll/processing tasks from publishing the same NWS alert.
    with sqlite3.connect(DATABASE_PATH, timeout=30) as db:
        cursor = db.execute(
            "INSERT OR IGNORE INTO facebook_posts(alert_id,facebook_post_id,posted_at) VALUES(?,?,?)",
            (alert_id, "__PENDING__", datetime.now(timezone.utc).isoformat()))
        if cursor.rowcount == 0:
            log.info("Facebook duplicate suppressed for NWS alert %s", alert_id)
            return True

    headline = str(props.get("headline") or event).strip()
    areas = " ".join(str(props.get("areaDesc") or "Affected areas are listed in the official NWS alert.").split())
    severity = str(props.get("severity") or "Not specified")
    urgency = str(props.get("urgency") or "Not specified")
    expires = iso(props.get("expires"))
    official_url = str(props.get("web") or props.get("id") or "")
    message = (
        f"⚠️ NATIONAL WEATHER SERVICE {event.upper()}\n\n"
        f"{headline}\n\n"
        f"Affected areas: {areas}\n"
        f"Severity: {severity} | Urgency: {urgency}\n"
        f"Expires: {expires}\n\n"
        "This is an automated supplemental alert from Carolina Severe Weather Alerts HQ. "
        "Follow the official National Weather Service alert and local emergency instructions. "
        "Do not rely on this social media post as your only source of warnings."
    )
    if len(message) > 60000:
        message = message[:59997] + "..."
    endpoint = f"https://graph.facebook.com/{FACEBOOK_GRAPH_API_VERSION}/{FACEBOOK_PAGE_ID}/feed"
    payload = {"message": message, "access_token": FACEBOOK_PAGE_ACCESS_TOKEN}
    if official_url.startswith("https://"):
        payload["link"] = official_url
    try:
        async with session.post(endpoint, data=payload) as response:
            result = await response.json(content_type=None)
            if response.status >= 400 or not result.get("id"):
                log.error("Facebook alert publish failed for NWS alert %s (HTTP %s): %s", alert_id, response.status,
                          result.get("error", {}).get("message", "No post ID returned"))
                with sqlite3.connect(DATABASE_PATH) as db:
                    db.execute("DELETE FROM facebook_posts WHERE alert_id=? AND facebook_post_id='__PENDING__'",
                               (alert_id,))
                return False
        with sqlite3.connect(DATABASE_PATH) as db:
            db.execute("UPDATE facebook_posts SET facebook_post_id=?, posted_at=? WHERE alert_id=? AND facebook_post_id='__PENDING__'",
                       (str(result["id"]), datetime.now(timezone.utc).isoformat(), alert_id))
        log.info("Published NWS %s alert %s to configured Facebook Page (post id %s)", event, alert_id, result["id"])
        return True
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        log.exception("Facebook alert publishing request failed for NWS alert %s", alert_id)
        with sqlite3.connect(DATABASE_PATH) as db:
            db.execute("DELETE FROM facebook_posts WHERE alert_id=? AND facebook_post_id='__PENDING__'",
                       (alert_id,))
        return False


async def deliver_alert(feature: dict[str, Any], *, force: bool = False, target_guild: discord.Guild | None = None) -> int:
    props = feature.get("properties") or {}
    alert_id = str(feature.get("id") or props.get("id") or "")
    if not alert_id:
        return
    event = str(props.get("event") or "NWS Alert")
    event_folded = event.casefold()
    is_warning_or_watch = "warning" in event_folded or "watch" in event_folded
    if not force and is_warning_or_watch and alert_affects_facebook_states(props):
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as facebook_session:
            await post_facebook_alert(facebook_session, alert_id, props, event)

    if was_posted(alert_id) and not force:
        return 0
    office_id = office_from_alert(props)
    if not office_id:
        return 0
    channels = await channels_for_office(office_id, target_guild)
    if not channels:
        expected_categories = sorted(STATE_NAMES[s].upper() for s in OFFICE_STATES.get(office_id, set()))
        log.warning("No state-category channels found for %s (%s); expected_categories=%r; guild=%s; available_matching_channels=%r",
                    office_id, channel_slug(office_id), expected_categories,
                    getattr(target_guild, "id", "all"),
                    [c.name for c in (target_guild.text_channels if target_guild else bot.get_all_channels())
                     if isinstance(c, discord.TextChannel) and c.name == channel_slug(office_id)])
        return 0
    headline = props.get("headline") or event
    if len(headline) > 3900:
        headline = headline[:3897] + "..."
    embed = discord.Embed(title=f"{event} — {office_id}", description=headline,
        color=discord.Color.red() if "warning" in event_folded else discord.Color.orange(),
        url=props.get("web") or feature.get("id"))
    embed.add_field(name="Office", value=f"{office_id} — {OFFICES[office_id]['name']}", inline=False)
    affected_areas = " ".join(str(props.get("areaDesc") or "").split()) or "Not specified by the National Weather Service."
    if len(affected_areas) > 1024:
        affected_areas = affected_areas[:1021].rsplit(" ", 1)[0] + "..."
    embed.add_field(name="Counties / Parishes Affected", value=affected_areas, inline=False)
    embed.add_field(name="Severity", value=props.get("severity") or "Unknown", inline=True)
    embed.add_field(name="Urgency", value=props.get("urgency") or "Unknown", inline=True)
    embed.add_field(name="Certainty", value=props.get("certainty") or "Unknown", inline=True)
    embed.add_field(name="Effective", value=iso(props.get("effective")), inline=True)
    embed.add_field(name="Expires", value=iso(props.get("expires")), inline=True)
    embed.add_field(name="Status", value=props.get("status") or "Unknown", inline=True)
    embed.set_footer(text="Carolina Severe Weather Alerts HQ • National Weather Service")

    # Warning and Watch alerts carry the full official NWS product text.
    # Send it as follow-up messages so Discord's 2,000-character message
    # limit never forces us to truncate the product.
    product_messages: list[str] = []
    if is_warning_or_watch:
        product_parts = []
        official_description = str(props.get("description") or "").strip()
        official_instruction = str(props.get("instruction") or "").strip()
        if official_description:
            product_parts.append("**NWS Product Description**\n" + official_description)
        if official_instruction:
            product_parts.append("**NWS Instructions**\n" + official_instruction)
        full_product = "\n\n".join(product_parts) or "The NWS feed did not provide description or instruction text."
        prefix = "**FULL NATIONAL WEATHER SERVICE PRODUCT TEXT**\n"
        limit = 1850 - len(prefix)
        chunks = []
        while full_product:
            if len(full_product) <= limit:
                chunks.append(full_product)
                break
            split_at = full_product.rfind("\n", 0, limit)
            if split_at < limit // 2:
                split_at = full_product.rfind(" ", 0, limit)
            if split_at < limit // 2:
                split_at = limit
            chunks.append(full_product[:split_at])
            full_product = full_product[split_at:].lstrip()
        total = len(chunks)
        product_messages = [
            prefix + (f"Part {index}/{total}\n" if total > 1 else "") + chunk
            for index, chunk in enumerate(chunks, start=1)
        ]

    delivered = 0
    for channel in channels:
        try:
            await channel.send(embed=embed)
            for product_message in product_messages:
                await channel.send(product_message)
            delivered += 1
        except discord.Forbidden:
            log.exception("Discord permission denied posting alert %s in #%s (%s)", alert_id, channel.name, channel.id)
        except discord.HTTPException:
            log.exception("Discord HTTP failure posting alert %s in #%s (%s)", alert_id, channel.name, channel.id)
    if delivered:
        mark_posted(alert_id, office_id, props.get("messageType") or "Alert")
        log.info("Posted %s from %s to %d state channel copies%s", event, office_id, delivered,
                 " (manual replay)" if force else "")
    return delivered


@bot.tree.command(name="pushactive", description="Repost all currently active NWS alerts to their applicable WFO/state channels")
@discord.app_commands.default_permissions(manage_guild=True)
async def push_active_alerts(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Run this command inside the alert Discord server.", ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True, thinking=True)
    timeout = aiohttp.ClientTimeout(total=90)
    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            alerts = await fetch_active_alerts(session)
    except Exception:
        log.exception("Manual active-alert replay could not retrieve the NWS feed")
        await interaction.followup.send("Could not retrieve the live NWS active-alert feed. No messages were reposted.", ephemeral=True)
        return

    delivered_alerts = 0
    delivered_copies = 0
    unmapped = 0
    for feature in alerts:
        props = feature.get("properties") or {}
        if not office_from_alert(props):
            unmapped += 1
            continue
        copies = await deliver_alert(feature, force=True, target_guild=interaction.guild)
        if copies:
            delivered_alerts += 1
            delivered_copies += copies

    log.info("Manual NWS active-alert replay completed: %d active feed records, %d alerts delivered, %d channel copies, %d unmapped",
             len(alerts), delivered_alerts, delivered_copies, unmapped)
    await interaction.followup.send(
        "**NWS active-alert replay completed**\n"
        f"Active feed records: **{len(alerts)}**\n"
        f"Alerts reposted: **{delivered_alerts}**\n"
        f"Channel copies delivered: **{delivered_copies}**\n"
        f"Unmapped issuing offices: **{unmapped}**\n"
        "Only applicable WFO/state channels were targeted. Facebook and removed SPC/hurricane/tsunami channels were not touched.",
        ephemeral=True,
    )


@tasks.loop(seconds=POLL_SECONDS)
async def poll_nws() -> None:
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        try:
            alerts = await fetch_active_alerts(session)
            log.info("NWS active feed returned %d alerts", len(alerts))
            for feature in alerts:
                await deliver_alert(feature)
        except Exception:
            log.exception("Nationwide NWS active-alert polling failed")


@poll_nws.before_loop
async def before_poll() -> None:
    await bot.wait_until_ready()


async def remove_optional_alert_channels(guild: discord.Guild) -> None:
    """Remove SPC, hurricane-center, and tsunami-center channels/categories."""
    channel_names = {
        "spc-outlooks", "spc-mesoscale-discussions",
        "nhc-bulletins", "cphc-bulletins",
    }
    category_names = {
        "STORM PREDICTION CENTER",
        "HURRICANE CENTERS",
    }
    for channel in list(guild.text_channels):
        if channel.name in channel_names:
            await channel.delete(reason="User requested removal of SPC, hurricane, and tsunami channels")
            log.info("Removed optional alert channel #%s", channel.name)
    for category in list(guild.categories):
        if category.name in category_names:
            # Delete any remaining children in these dedicated categories.
            for child in list(category.channels):
                await child.delete(reason="User requested removal of SPC, hurricane, and tsunami channels")
            await category.delete(reason="User requested removal of SPC, hurricane, and tsunami categories")
            log.info("Removed optional alert category %s", category.name)


@bot.event
async def on_ready() -> None:
    log.info("Logged in as %s (%s)", bot.user, bot.user.id if bot.user else "?")
    log.info("Discord READY; connected guild IDs: %s", [guild.id for guild in bot.guilds])
    timeout = aiohttp.ClientTimeout(total=90)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        try:
            await load_nws_coverage(session)
        except Exception:
            log.exception("Could not load official NOAA WFO/state coverage; channel setup skipped")
            return
    for guild in bot.guilds:
        # Provision the two high-priority tsunami destinations before the much
        # larger WFO directory so WFO setup cannot delay their ACL configuration.
        try:
            await ensure_tsunami_channels(guild)
        except discord.Forbidden:
            log.exception("Cannot provision PTWC/NTWC channels in %s; bot needs Manage Channels and Manage Roles.", guild.name)
        except Exception:
            log.exception("PTWC/NTWC channel provisioning failed in %s", guild.name)
        try:
            await ensure_server_layout(guild)
        except discord.Forbidden:
            log.exception("Cannot finish WFO channel setup in %s. Grant Manage Channels and Manage Roles permissions.", guild.name)
        except Exception:
            log.exception("WFO alert-channel setup failed in %s", guild.name)
        try:
            await remove_optional_alert_channels(guild)
        except discord.Forbidden:
            log.exception("Cannot remove optional alert channels in %s; bot needs Manage Channels.", guild.name)
        except Exception:
            log.exception("Optional alert-channel removal failed in %s", guild.name)
    if not poll_nws.is_running():
        poll_nws.start()
    if not poll_hazardous_weather_outlooks.is_running():
        poll_hazardous_weather_outlooks.start()
    if not poll_tsunami_centers.is_running():
        poll_tsunami_centers.start()


def directory_pages() -> list[str]:
    """Build Discord-safe pages of the complete state-by-state WFO channel directory."""
    sections: list[str] = []
    for state_code in sorted(STATE_NAMES, key=lambda code: STATE_NAMES[code].casefold()):
        office_ids = sorted(
            (office_id for office_id, states in OFFICE_STATES.items() if state_code in states),
            key=lambda office_id: channel_slug(office_id).casefold(),
        )
        if not office_ids:
            continue
        category = STATE_NAMES[state_code].upper()
        sections.append(category + "\n" + "\n".join(f"• #{channel_slug(office_id)}" for office_id in office_ids))
    pages: list[str] = []
    current = ""
    for section in sections:
        candidate = section if not current else current + "\n\n" + section
        if len(candidate) > 1900 and current:
            pages.append(current)
            current = section
        else:
            current = candidate
    if current:
        pages.append(current)
    return pages


@bot.tree.command(name="verifywfo", description="Audit every expected WFO channel against this Discord server")
async def verify_wfo(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Run this command inside the alert Discord server.", ephemeral=True)
        return
    if not OFFICE_STATES:
        await interaction.response.send_message("NOAA WFO coverage has not loaded yet. Try again shortly.", ephemeral=True)
        return

    guild = interaction.guild
    expected = 0
    present = 0
    missing_by_state: dict[str, list[str]] = {}
    read_only_ok = 0
    read_only_unverified = 0
    for state_code in sorted(STATE_NAMES, key=lambda code: STATE_NAMES[code].casefold()):
        office_ids = sorted(
            (office_id for office_id, states in OFFICE_STATES.items() if state_code in states),
            key=lambda office_id: channel_slug(office_id).casefold(),
        )
        if not office_ids:
            continue
        category_name = STATE_NAMES[state_code].upper()
        category = discord.utils.get(guild.categories, name=category_name)
        for office_id in office_ids:
            expected += 1
            name = channel_slug(office_id)
            channel = next(
                (item for item in guild.text_channels
                 if item.name == name and item.category_id == (category.id if category else None)),
                None,
            )
            if channel is None:
                missing_by_state.setdefault(STATE_NAMES[state_code], []).append(f"#{name}")
                continue
            present += 1
            overwrite = channel.overwrites_for(guild.default_role)
            if (overwrite.view_channel is True and overwrite.read_message_history is True
                    and overwrite.send_messages is False
                    and overwrite.send_messages_in_threads is False
                    and overwrite.create_public_threads is False
                    and overwrite.create_private_threads is False
                    and overwrite.add_reactions is False):
                read_only_ok += 1
            else:
                read_only_unverified += 1

    tsunami_lines = []
    tsunami_category = discord.utils.get(guild.categories, name="TSUNAMI WARNING CENTERS")
    for config in TSUNAMI_FEEDS.values():
        channel = discord.utils.get(guild.text_channels, name=config["channel"])
        if channel is None:
            tsunami_lines.append(f"Missing tsunami channel: #{config['channel']}")
        elif tsunami_category is None or channel.category_id != tsunami_category.id:
            tsunami_lines.append(f"Misplaced tsunami channel: #{config['channel']}")
        else:
            overwrite = channel.overwrites_for(guild.default_role)
            is_read_only = (
                overwrite.view_channel is True and overwrite.read_message_history is True
                and overwrite.send_messages is False
                and overwrite.send_messages_in_threads is False
                and overwrite.create_public_threads is False
                and overwrite.create_private_threads is False
                and overwrite.add_reactions is False
            )
            tsunami_lines.append(f"{'#' + config['channel']}: present; " +
                                 ("read-only permissions verified" if is_read_only else "read-only permissions NOT verified"))

    lines = [
        "**Live WFO Channel Audit**",
        f"NOAA WFOs loaded: **{len(OFFICE_STATES)}**",
        f"Expected state-category channel placements: **{expected}**",
        f"Present: **{present}/{expected}**",
        f"Missing placements: **{expected - present}**",
        f"Read-only verified: **{read_only_ok}/{present}**",
    ]
    if read_only_unverified:
        lines.append(f"Read-only permissions need review: **{read_only_unverified}**")
    if missing_by_state:
        lines.append("\n**Missing channels by state/category**")
        for state_name, names in missing_by_state.items():
            lines.append(f"**{state_name}:** {', '.join(names)}")
    if tsunami_lines:
        lines.append("\n**Tsunami channels**")
        lines.extend(tsunami_lines)
    report = "\n".join(lines)
    chunks = [report[i:i + 1850] for i in range(0, len(report), 1850)]
    await interaction.response.send_message(chunks[0], ephemeral=True)
    for chunk in chunks[1:]:
        await interaction.followup.send(chunk, ephemeral=True)


@bot.tree.command(name="diagnosepermissions", description="Inspect the bot's effective Discord permissions without changing anything")
async def diagnose_permissions(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Run this command inside the alert Discord server.", ephemeral=True)
        return

    guild = interaction.guild
    member = guild.me
    if member is None and bot.user is not None:
        try:
            member = await guild.fetch_member(bot.user.id)
        except discord.HTTPException:
            member = None
    if member is None:
        await interaction.response.send_message("Could not retrieve the bot's server member record.", ephemeral=True)
        return

    gp = member.guild_permissions
    role_lines = [
        f"{role.name} (position {role.position}; managed={role.managed})"
        for role in sorted(member.roles, key=lambda item: item.position, reverse=True)
    ]
    lines = [
        "**Bot Permission Diagnostic — read-only check**",
        f"Bot member: {member} ({member.id})",
        f"Server permissions: Manage Channels={gp.manage_channels}; Manage Roles={gp.manage_roles}; Administrator={gp.administrator}",
        "Bot roles (highest first): " + "; ".join(role_lines),
    ]

    category = discord.utils.get(guild.categories, name="NORTH CAROLINA")
    if category is None:
        lines.append("NORTH CAROLINA category: NOT FOUND")
    else:
        cp = category.permissions_for(member)
        everyone_overwrite = category.overwrites_for(guild.default_role)
        bot_role_overwrites = [
            f"{role.name}: {overwrite.pair()[0]} / {overwrite.pair()[1]}"
            for role, overwrite in category.overwrites.items()
            if role == member or (isinstance(role, discord.Role) and role in member.roles)
        ]
        lines.append(
            f"NORTH CAROLINA category effective permissions: "
            f"Manage Channels={cp.manage_channels}; Manage Roles={cp.manage_roles}; "
            f"View Channel={cp.view_channel}; Send Messages={cp.send_messages}"
        )
        lines.append(
            "Category @everyone overwrite: "
            f"view={everyone_overwrite.view_channel}, send={everyone_overwrite.send_messages}, "
            f"history={everyone_overwrite.read_message_history}"
        )
        if bot_role_overwrites:
            lines.append("Category bot/member-role overwrites: " + "; ".join(bot_role_overwrites))

        sample = next(
            (channel for channel in guild.text_channels
             if channel.category_id == category.id and channel.name.startswith("wfo-")),
            None,
        )
        if sample is not None:
            effective = sample.permissions_for(member)
            lines.append(
                f"Sample channel #{sample.name} effective permissions: "
                f"Manage Channels={effective.manage_channels}; Manage Roles={effective.manage_roles}; "
                f"View Channel={effective.view_channel}; Send Messages={effective.send_messages}"
            )
            lines.append(
                "Sample channel @everyone overwrite: "
                + str(sample.overwrites_for(guild.default_role))
            )
        else:
            lines.append("No WFO text channel found under NORTH CAROLINA to inspect.")

    report = "\n".join(lines)
    await interaction.response.send_message(report[:1900], ephemeral=True)


@bot.tree.command(name="testdelivery", description="Send clearly labeled test embeds to a WFO, NTWC, and PTWC channel")
@discord.app_commands.default_permissions(manage_guild=True)
async def test_delivery(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Run this command inside the alert Discord server.", ephemeral=True)
        return

    await interaction.response.defer(ephemeral=True, thinking=True)
    guild = interaction.guild
    wfo_channel = next(
        (channel for channel in guild.text_channels
         if channel.name.startswith("wfo-") and channel.category is not None),
        None,
    )
    ntwc_channel = discord.utils.get(guild.text_channels, name="ntwc-alerts")
    ptwc_channel = discord.utils.get(guild.text_channels, name="ptwc-alerts")
    nhc_channel = discord.utils.get(guild.text_channels, name="nhc-bulletins")
    cphc_channel = discord.utils.get(guild.text_channels, name="cphc-bulletins")
    results: list[str] = []

    for label, channel in (("WFO", wfo_channel), ("NTWC", ntwc_channel), ("PTWC", ptwc_channel),
                           ("NHC", nhc_channel), ("CPHC", cphc_channel)):
        if channel is None:
            results.append(f"{label}: channel not found")
            continue
        embed = discord.Embed(
            title=f"TEST MESSAGE — {label} delivery",
            description="This is a controlled delivery test from Carolina Severe Weather Alerts HQ. No active warning is being issued.",
            color=discord.Color.blue(),
            timestamp=datetime.now(timezone.utc),
        )
        embed.add_field(name="Destination", value=f"#{channel.name}", inline=True)
        embed.set_footer(text="TEST ONLY • Not an official NWS alert")
        try:
            await channel.send(embed=embed)
            results.append(f"SUCCESS: test embed posted in #{channel.name}")
        except discord.Forbidden:
            member = guild.me
            perms = channel.permissions_for(member) if member else None
            category_perms = channel.category.permissions_for(member) if member and channel.category else None
            everyone = channel.overwrites_for(guild.default_role)
            bot_member_overwrite = channel.overwrites_for(member) if member else None
            role_lines = []
            if member:
                for role in member.roles:
                    if role != guild.default_role:
                        ow = channel.overwrites_for(role)
                        if any(getattr(ow, key, None) is not None for key in ("view_channel", "send_messages", "embed_links")):
                            role_lines.append(f"{role.name}:view={ow.view_channel},send={ow.send_messages},embed={ow.embed_links}")
            results.append(
                f"FAILED: #{channel.name} 403; effective view={getattr(perms,'view_channel',None)} "
                f"send={getattr(perms,'send_messages',None)} embed={getattr(perms,'embed_links',None)}; "
                f"category view={getattr(category_perms,'view_channel',None)} "
                f"send={getattr(category_perms,'send_messages',None)}; "
                f"@everyone send={everyone.send_messages}; "
                f"bot-member send={getattr(bot_member_overwrite,'send_messages',None)} "
                f"embed={getattr(bot_member_overwrite,'embed_links',None)}; "
                f"bot-role overwrites={'; '.join(role_lines) or 'none'}"
            )
        except discord.HTTPException as exc:
            results.append(f"FAILED: #{channel.name} returned Discord HTTP error {exc.status}")

    await interaction.followup.send("**Controlled delivery test**\\n" + "\\n".join(results), ephemeral=True)


@bot.tree.command(name="testtsunami", description="Post a clearly labeled Pacific-wide tsunami simulation to the PTWC channel")
@discord.app_commands.default_permissions(manage_guild=True)
async def test_tsunami(interaction: discord.Interaction) -> None:
    """Send a simulation only; this is never an official tsunami warning."""
    if interaction.guild is None:
        await interaction.response.send_message(
            "Run this command inside the alert Discord server.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True, thinking=True)
    channel = discord.utils.get(interaction.guild.text_channels, name="ptwc-alerts")
    if channel is None:
        await interaction.followup.send(
            "PTWC test failed: #ptwc-alerts was not found. Create the channel or repair its setup, then retry.",
            ephemeral=True,
        )
        return

    embed = discord.Embed(
        title="TEST ONLY — PACIFIC-WIDE TSUNAMI WARNING SIMULATION",
        description=(
            "**THIS IS A DRILL MESSAGE — NOT AN OFFICIAL WARNING.**\n\n"
            "Carolina Severe Weather Alerts HQ is testing Pacific-wide tsunami message delivery. "
            "This simulation does not represent an observed tsunami, an issued warning, or an "
            "instruction from the Pacific Tsunami Warning Center."
        ),
        color=discord.Color.orange(),
        timestamp=datetime.now(timezone.utc),
    )
    embed.add_field(
        name="Simulated Coverage",
        value="Pacific Ocean basin — Pacific-wide (simulation only)",
        inline=False,
    )
    embed.add_field(
        name="Required Action",
        value="**No action is required.** Do not evacuate or change plans because of this test.",
        inline=False,
    )
    embed.add_field(
        name="Message Origin",
        value="Carolina Severe Weather Alerts HQ — internal delivery test",
        inline=False,
    )
    embed.set_footer(text="TEST / DRILL • NOT AN OFFICIAL NOAA / PTWC PRODUCT")
    try:
        await channel.send(embed=embed)
    except discord.Forbidden:
        await interaction.followup.send(
            "PTWC test failed: Discord denied permission to send in #ptwc-alerts. "
            "Grant the bot View Channel, Send Messages, and Embed Links.",
            ephemeral=True,
        )
        return
    except discord.HTTPException as exc:
        await interaction.followup.send(
            f"PTWC test failed: Discord returned HTTP error {exc.status}.",
            ephemeral=True,
        )
        return

    await interaction.followup.send(
        "SUCCESS: the clearly labeled Pacific-wide tsunami simulation was posted in #ptwc-alerts. "
        "It is marked TEST ONLY and explicitly says no action is required.",
        ephemeral=True,
    )


@bot.tree.command(name="directory", description="Show all NWS alert channels alphabetically by state")
async def directory(interaction: discord.Interaction) -> None:
    pages = directory_pages()
    await interaction.response.send_message(
        f"**NWS Alert Channel Directory — Page 1/{len(pages)}**\n{pages[0]}",
        ephemeral=True,
    )
    for index, page in enumerate(pages[1:], start=2):
        await interaction.followup.send(
            f"**NWS Alert Channel Directory — Page {index}/{len(pages)}**\n{page}",
            ephemeral=True,
        )


@bot.command(name="directory")
async def directory_prefix(ctx: commands.Context) -> None:
    pages = directory_pages()
    for index, page in enumerate(pages, start=1):
        await ctx.send(f"**NWS Alert Channel Directory — Page {index}/{len(pages)}**\n{page}")


@bot.command(name="tsunami")
async def tsunami(ctx: commands.Context) -> None:
    lines = [f"{code} — {config['name']} -> #{config['channel']}" for code, config in TSUNAMI_FEEDS.items()]
    await ctx.reply("Official NOAA Tsunami Warning Center feeds\n" + "\n".join(lines), mention_author=False)


@bot.command(name="offices")
async def offices(ctx: commands.Context) -> None:
    lines = [f"`{code}` — {info['name']} → `#{channel_slug(code)}` — {', '.join(STATE_NAMES[s] for s in sorted(OFFICE_STATES.get(code, set())))}" for code, info in OFFICES.items()]
    await ctx.reply("**Configured NWS offices and state coverage**\n" + "\n".join(lines), mention_author=False)


if __name__ == "__main__":
    init_db()
    bot.run(DISCORD_TOKEN)