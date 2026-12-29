# Curatorr Wiki

Curatorr is a self-hosted Plex, Jellyfin, Emby and Navidrome companion for playback tracking, smart playlists, artist discovery, and optional Lidarr automation.

Use this wiki as the operational source of truth for setup, playback sources, integrations, and day-to-day administration.

Stable is **0.1.123**. The page guides below describe the stable interface unless labelled 1.0. Older stable screenshots were captured against v0.1.100. [Music Assistant](Music-Assistant.md) can record listening alongside your primary server.

## Public 1.0 preview

The refreshed interface and Plex Listening Room are available through a separate preview image. Start with the [preview guide](1.0-Preview.md), [installation/migration/rollback](1.0-Preview-Migration.md), [screenshots](1.0-Preview-Screenshots.md) and [player guide](Listening-Room.md). Stable latest remains on 0.1.123.

![1.0 preview Overview](../media/1.0-preview/01-overview.png)

## Stable interface screenshots

### Overview

![Curatorr Overview](../media/curatorr-dashboard.png)

### Discover

![Curatorr discover page](../media/curatorr-discover.png)

### Playlists

![Curatorr playlists page](../media/curatorr-playlists.png)

### Login

![Curatorr login page](../media/curatorr-login.png)

## Start Here

1. [Quick Start](Quick-Start.md)
2. [Configuration](Configuration.md)
3. [Authentication and Roles](Authentication-and-Roles.md)
4. [Integrations](Integrations.md)
5. [Artist Suggestions and Lidarr Activity](Artist-Suggestions-and-Lidarr-Activity.md)
6. [Discover](Discover.md)
7. [Smart Playlists](Smart-Playlists.md)
8. [Troubleshooting](Troubleshooting.md)
9. [FAQ](FAQ.md)

## Page Guides

- [Overview and Now Playing](Overview.md)
- [Listening Report](Listening-Report.md)
- [Playlist Imports](Playlist-Imports.md)
- [Playlist Backup and Restore](Playlist-Backup.md)
- [Full Installation Backup and Restore](Installation-Backup.md)
- [Music Assistant](Music-Assistant.md)
- [Track Analysis](Track-Analysis.md)
- [History](History.md)
- [Tracks](Tracks.md)
- [Blend](Blend.md)
- [User Profile](User-Profile.md)

## What Curatorr Solves

- Tracks plays from Plex, Jellyfin, or Emby, with optional Tautulli repair and backfill on Plex installs.
- Builds per-user smart playlists directly in the connected media server using real listening behavior.
- Builds configurable `Curatorr` rotating playlists and Daily Mix playlists from the same scoring data.
- Supports feature-driven playlist shaping with BPM, key, Camelot, energy, and danceability when track analysis has been run.
- Ranks catalog and Last.fm similar-artist suggestions together in Discover's Artist Pipeline.
- Supports personal playlists, blended playlists, Daily Mix, and external discovery.
- Optionally connects to Lidarr to queue artists, pick starter albums, and progressively expand catalogs.
- Supports Last.fm history sync and station playlists, plus ListenBrainz playlist suggestions.

## Key Product Capabilities

- Multi-server support across Plex, Jellyfin, and Emby, with optional Tautulli live source or gap-fill support on Plex.
- Music Assistant listener mapping, live play tracking, and Now Playing fallback.
- Listening reports with period comparisons, activity heatmaps, tags, decades, and listening fingerprints.
- Per-user track tiers: `Belter`, `Decent`, `Half Decent`, `Skip`, and `Curatorr`.
- A guided playlist builder with personal, blend, and global audiences, reusable templates, content filters, deduplication, audio profiles, and artwork controls.
- Playlist imports from Plex, Spotify, TIDAL, supported URLs, M3U/M3U8, Last.fm, and ListenBrainz, with missing-track review and refresh schedules.
- Playlist backup files covering smart, global, imported, static, and system playlists, restorable on a new media server, plus backup-only copies of Plex playlists and M3U export.
- Coverage-aware preset gating so BPM/key-driven presets disable themselves when the required analysis data is unavailable.
- Optional analyzer sidecar for first-party BPM/key/Camelot/energy/danceability enrichment.
- Local admin account plus media-server sign-in support, including Plex Home profiles on Plex installs.
- Admin preview mode so the local admin can inspect the app as another Plex user.
- Per-user Last.fm and ListenBrainz integrations from User Profile.
- Theme customization for both global defaults and per-user appearance.

## Operational Endpoints

- `GET /healthz`
- `GET /api/version` (authenticated)
- `GET /api/logs` (authenticated)
