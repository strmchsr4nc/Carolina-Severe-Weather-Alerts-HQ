# Carolina Severe Weather Alerts HQ

A standalone Discord bot for routing National Weather Service alerts into individual Weather Forecast Office (WFO) channels. This project is separate from StormPulse.

## Initial coverage
North Carolina, South Carolina, Virginia, Kentucky, Tennessee, and Georgia.

## Office channels

Discord text-channel names are conventionally lowercase, the bot creates these slugs automatically. The uppercase WFO code and office name are the display labels used in documentation and alert embeds.

| Display label | Discord channel |
|---|---|
| KRAH (Raleigh, NC) | `#krah` |
| KGSP (Greenville-Spartanburg, SC) | `#kgsp` |
| KCAE (Columbia, SC) | `#kcae` |
| KCHS (Charleston, SC) | `#kchs` |
| KILM (Wilmington, NC) | `#kilm` |
| KMHX (Morehead City, NC) | `#kmhx` |
| KRNK (Blacksburg, VA) | `#krnk` |
| KAKQ (Wakefield, VA) | `#kakq` |
| KLWX (Baltimore/Washington, DC/MD/VA) | `#klwx` |
| KLMK (Louisville, KY) | `#klmk` |
| KJKL (Jackson, KY) | `#kjkl` |
| KPAH (Paducah, KY) | `#kpah` |
| KOHX (Nashville, TN) | `#kohx` |
| KMRX (Morristown, TN) | `#kmrx` |
| KMEG (Memphis, TN) | `#kmeg` |
| KFFC (Peachtree City/Atlanta, GA) | `#kffc` |

Only office channels are used; there are no regional alert channels.

## Setup

1. Create a Discord application and bot in the Discord Developer Portal.
2. Enable the bot and invite it to your server with `Manage Channels`, `View Channels`, `Send Messages`, and `Embed Links` permissions. Message Content Intent is not required for the alert pipeline.
3. On startup, the bot automatically creates the `NWS OFFICE ALERTS` category and all configured WFO channels. Existing matching channels are reused; no regional channels are created.
4. Copy `.env.example` to `.env`, then set `DISCORD_TOKEN` and a real contact in `NWS_USER_AGENT`.
5. Run locally:

   ```bash
   python -m venv .venv
   # Windows: .venv\Scripts\activate
   # macOS/Linux: source .venv/bin/activate
   pip install -r requirements.txt
   python -m bot.main
   ```

Or use Docker Compose:

```bash
cp .env.example .env
# Edit .env
docker compose up -d --build
```

## Important routing behavior

The bot deliberately does **not** infer an issuing office from the alert's state. It attempts to resolve the office from NWS `senderName` metadata and posts only when the sender can be matched to a configured WFO. Unmatched alerts are logged and held back rather than being sent to the wrong office.

This is an initial scaffold, not production-ready routing. Before relying on it for operational awareness, validate sender metadata against live NWS payloads for every office and add official WFO resolution/fallback logic. NWS alerts are informational and do not replace NOAA Weather Radio, Wireless Emergency Alerts, or official local guidance.

## Current MVP limitations

- First-seen alerts are posted once; update/cancel message lifecycle and edit-in-place behavior are a next milestone.
- Sender-name matching is intentionally conservative and needs live-feed validation.
- The configured office list is a starting set, not a guarantee that it covers every office whose forecast area intersects the six states.
- Run continuously on a host/container service. GitHub Actions is not suitable as the only always-on runtime.

## Commands

- `!offices` — list configured offices and channel routing.

## License

Choose a license before publishing the repository.
