# GalleryDL for SDCodex

Manage background downloads from supported sites with `gallery-dl` and `yt-dlp` through SDCodex.

## Features

- Create and run persistent download tasks, inspect task history, and follow live logs.
- Submit one-time URLs for quick downloads.
- Configure source credentials through OAuth and manage downloader configuration.
- Set up slideshow kiosks from downloaded media.
- Pause or stop background work and monitor it from the app-wide task indicator.

## Storage

- `TASKS` — task definitions, outputs, and logs (`./tasks` → `/data/tasks`).
- `CONFIG` — `gallery-dl.conf`, kiosk settings, and credentials (`./config` → `/data/config`).
- `IMAGES` — quick-download and tool output (`./downloads` → `/data/downloads`).

Keep these mounted directories backed up. OAuth availability and download access depend on each source site's current policies and credentials. Install or update GalleryDL from the SDCodex Plugin Hub.
