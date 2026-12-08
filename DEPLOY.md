# Deployment

The bot runs on the VPS `66.116.251.242` (hostname `adity.app`) as a
systemd service, and is kept alive by an OpenShip scheduled job.

## Layout on the VPS

| Path | What it is |
| --- | --- |
| `/root/ontop` | git clone of this repo (`main` tracks `origin/main`) |
| `/root/ontop/.env` | `DISCORD_TOKEN` + `GOOGLE_APPLICATION_CREDENTIALS` (mode 600) |
| `/root/ontop/key.json` | Google service account key (mode 600) |
| `/root/ontop/.venv` | Python 3.12 virtualenv with the pinned dependencies |
| `/root/ontop/*.json`, `*.csv` | live registration state, git-ignored |
| `/usr/local/bin/ontop-watchdog` | health check + restart, run by OpenShip every 5 min |
| `/usr/local/bin/ontop-update` | pulls new commits and restarts, run by OpenShip every 5 min |
| `/var/log/ontop-watchdog.log` | watchdog log |
| `/etc/systemd/system/ontop-bot.service` | the service unit |

## The service

```
systemctl status ontop-bot
systemctl restart ontop-bot
journalctl -u ontop-bot -f
```

It restarts itself on any crash (`Restart=always`, no start rate limit), so
it comes back on its own after a bad deploy or a random exception.

## OpenShip jobs

Two scheduled jobs on the same server, both notifying the
`Ontop Ops (Discord)` channel when they intervene:

| Job | Schedule | What it does |
| --- | --- | --- |
| `ontop-bot watchdog` | every 5 min | restarts the bot if the unit is down, or if the process has lost its Discord gateway connection |
| `ontop-bot auto-update` | every 5 min | fast-forwards to `origin/main`, reinstalls dependencies, restarts, and rolls back if the bot does not come back healthy |

The watchdog exits `42` when it intervenes, which OpenShip reports as a
failed run and notifies about. A healthy run exits `0` and is silent.

## Updating

Push to `main`. Within five minutes the auto-update job picks it up,
restarts the bot, and rolls back automatically if the new code does not
come up healthy.

To update immediately:

```
ssh adity '/usr/local/bin/ontop-update'
```

## Notes

* Python 3.12 is required: `halwa.py` uses `asyncio.Runner()`, which only
  exists from 3.11 onwards. It is installed from the deadsnakes PPA.
* `requirements.txt` must stay UTF-8. It was UTF-16, which pip cannot read.
* `psutil` and `pytz` are direct dependencies and must stay pinned.
* Only one instance may run per bot token: Discord's gateway allows a
  single session per token, so do not run the bot locally while the VPS
  copy is up.

## Mod Panel

Run `/modpanel` once in a mod-only channel. Top row: a lobby picker that opens
that lobby's desk. Then Live status, Find team, Room ID (next ones first),
Lift ban, Backup, Clean threads, Close Open reg, Close T3 reg. The summary on
the panel (reg state, bookings, next room IDs) refreshes itself every minute
when something changed. Its location is saved in `mod_panel.json`; on every
startup it is refreshed, or re-posted in the same channel if it was deleted.

### Lobby desk

One card per lobby, only visible to the mod who opened it: slots, match times,
cancel state, and buttons for Copy names, Bookers, Reload, Resync slot list,
Room ID per match, Add team, Remove team (optionally posts a claim), Message
lobby (pings the lobby role) and Promote winner (Open lobbies). Mod Tools in an
IDP channel opens the desk for that lobby, so replies stay in that channel.
Add, Remove and Promote unlock once that registration closes.

Leftover enroll/update/delete threads are removed on their own: once in
the background a minute after boot, then every 30 minutes (idle 20 min, never
a thread an open flow is using).

## Crash safety

Every booking, cancel, claim and mod add is written to `state_snapshot.json`
(atomic write) the moment it happens, and restored on startup. Lobby and
claim JSON files are also written atomically. `/start` keeps the previous
day in `state_snapshot.prewipe.json`; "Backup now" writes
`state_snapshot.manual-<time>.json` and sends it to you.

## Cloud state mirror

The same state is mirrored to a hidden `_bot_state` tab in the existing
Google Sheets file (`GOOGLE_SHEET_ID`). This uses the service account the bot
already needs, so there is no extra account, credential or paid service.

| What | When |
| --- | --- |
| `state_snapshot.json` | after every booking, cancel, claim, mod add, reset |
| `cancelled_slots.json` | same |
| `lobby_*_teams.json`, `alt_lobby_*_teams.json`, `lobby_details*.json`, `mod_panel.json` | same |
| `timestamps.csv`, `registered_teams.csv`, `special_registered_teams.csv` | same |

The bundle is zlib-compressed, base64-encoded, and split across cells because
Sheets limits a cell to 50,000 characters. Pushes are debounced by about a
second and retried while Google is unreachable. They run in a worker thread:
a Sheets outage never blocks a booking, and local files are always written
first and stay authoritative.

On startup, before `on_ready` loads state, the bot pulls the cloud copy only
when it is newer than the local snapshot, or when the machine has no local
snapshot. A normal restart therefore keeps its newer local state; a fresh
machine bootstraps from the last cloud copy. To turn the mirror off (for a
local test), set `STATE_CLOUD=0`.

### Recovering on a new machine

1. Clone this repo and create `.venv`, then `pip install -r requirements.txt`.
2. Restore `.env` and the Google service-account key from your password
   manager or encrypted backup. These are secrets and are **not** in the
   cloud state tab.
3. Start the bot normally (`systemctl start ontop-bot`, or `python halwa.py`).
   The log should show `[cloud-state] restored N file(s) from cloud (...)`.
4. Keep the old machine stopped: Discord allows one gateway session per token.

A hard power loss can lose at most the last debounce window (about one
second) of cloud state; everything already written locally is safe, and the
next successful push brings the cloud copy up to date.

## Bans, cooldowns, blacklist

Rows are `[key, start_unix, duration_seconds, ...]`. Expired rows are ignored
(not deleted); a row without readable times stays active. Lift ban on the
Mod Panel deletes the matching rows right away.

## Logs

`bot_logs.txt` gets every line immediately, including errors and tracebacks,
and rolls over to `bot_logs.txt.1` at 10 MB.
