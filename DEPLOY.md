# Deployment

Ontop runs on any Linux machine. There is no required host, provider, or
supervisor-specific setup.

## Requirements

- Python 3.11 or newer; Python 3.12 is recommended.
- A Discord bot token.
- A Google service-account key with access to the spreadsheets configured in
  `constants/constants.py`.

## Configuration

Set these environment variables in the shell or in the service manager that
starts the bot:

| Variable | Required | Purpose |
| --- | --- | --- |
| `DISCORD_TOKEN` | Yes | Discord bot token |
| `GOOGLE_APPLICATION_CREDENTIALS` | Yes | Path to the Google service-account key |
| `STATE_DIR` | No | Directory for mutable state files; defaults to the app directory |
| `STATE_CLOUD` | No | Set to `0` to disable the cloud state mirror |
| `CLOUD_STATE_FORCE_RESTORE` | No | Set to `1` for one startup to restore cloud state even when local state looks newer |

Keep `.env` and the Google key private, for example with mode `600`.

## Setup on any machine

```bash
git clone <your-fork-or-remote-url> ontop
cd ontop
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
```

Create `.env` in the repository root:

```dotenv
DISCORD_TOKEN=...
GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account-key.json
```

For a direct shell run, load it and start the bot from the repository root:

```bash
set -a
. ./.env
set +a
.venv/bin/python halwa.py
```

Run from the repository root unless `STATE_DIR` is set. Several state files
are opened by relative filename, and `STATE_DIR` changes the working
directory to that directory at startup.

## Running under systemd

systemd is optional; any process manager that keeps the bot running works.
The following is a generic example using placeholders:

```ini
[Unit]
Description=Ontop Discord bot
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/path/to/ontop
EnvironmentFile=/path/to/ontop/.env
ExecStart=/path/to/ontop/.venv/bin/python /path/to/ontop/halwa.py
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Only one instance may run with a given bot token. Stop the old instance
before starting a replacement.

## Updating

```bash
git pull --ff-only origin main
.venv/bin/pip install -r requirements.txt
```

Then restart the bot with its process manager.

## State and crash safety

The bot's mutable state lives in the app directory by default, or in
`STATE_DIR` when that variable is set:

- `state_snapshot.json`
- `cancelled_slots.json`
- `lobby_*_teams.json` and `alt_lobby_*_teams.json`
- `lobby_details.json` and `lobby_details2.json`
- `mod_panel.json`
- `timestamps.csv`
- `registered_teams.csv` and `special_registered_teams.csv`

Bookings, cancellations, claims, and moderator additions update
`state_snapshot.json` atomically, and the snapshot is restored on startup.
`/start` retains the previous day's snapshot as
`state_snapshot.prewipe.json`. The Mod Panel Backup button writes a manual
snapshot and sends it to the moderator who requested it.

## Cloud state mirror

Unless `STATE_CLOUD=0`, the same state files are mirrored to a hidden
`_bot_state` tab in the existing Google Sheets spreadsheet. This uses the
Google service account the bot already needs; it does not require another
account, credential, card, or paid service.

Pushes are debounced for about one second and run off the event loop. Local
files are written first and remain authoritative; a Google Sheets failure
does not block a booking.

Each mirrored file is compressed and checksummed independently. If one file
is damaged, it is skipped and the remaining valid files can still be
restored; the older whole-bundle format is salvaged on a best-effort basis
as well.

On startup, the bot compares the cloud snapshot timestamp with the local
snapshot. It restores the cloud copy when the cloud copy is newer, or when
the local snapshot is missing or unusable. A normal restart therefore keeps
its local state, while a fresh machine boots from the last mirrored state.
Before cloud files replace existing local files, the overwritten files are
kept as `*.precloudrestore.*` backups.

If local registration state is readable but wrong, stop the bot, start it
once with `CLOUD_STATE_FORCE_RESTORE=1`, confirm the restored state, and
then remove that variable before normal operation.

Secrets and logs are not mirrored. `.env`, the Google key, `bot_logs.txt`,
and `command_log.txt` stay only on the machine running the bot.

## Replacing a machine

1. Stop the old bot and make sure it cannot restart automatically.
2. Clone the repository and install the dependencies on the new machine.
3. Restore `.env` and the Google service-account key.
4. Start the bot.
5. Confirm the log reports a cloud restore when expected, for example:

   ```text
   [cloud-state] restored N file(s) from cloud (...)
   ```

   If the replacement machine has a readable but wrong local snapshot,
   start it once with `CLOUD_STATE_FORCE_RESTORE=1` instead, then unset
   the variable.

6. Check the registration and Mod Panel state before reopening registration.

A hard power loss can lose at most the last roughly one-second debounce
window of cloud state. Anything already written locally remains available
on that machine, and the next successful push updates the cloud copy.

## Logs

- `bot_logs.txt` receives bot output immediately and rolls over to
  `bot_logs.txt.1` at 10 MB.
- `command_log.txt` receives buffered command audit entries and rolls over
  similarly.

## Notes

- `requirements.txt` must remain UTF-8.
- Keep `psutil` and `pytz` pinned in `requirements.txt`.
- In a container, mount `STATE_DIR` on persistent storage; otherwise state
  can disappear when the container is recreated.
