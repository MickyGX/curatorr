<p align="center">
  <img src="docs/media/curatorr-full-logo.png" alt="Curatorr - Music that moves with you" width="640" />
</p>
<p align="center">
  <a href="https://github.com/MickyGX/curatorr/releases/latest"><img src="https://img.shields.io/github/v/release/MickyGX/curatorr?display_name=release&label=latest%20release" alt="Latest release" /></a>
  <a href="https://discord.gg/TvrxJWD4PK"><img src="https://img.shields.io/badge/Discord-Join%20the%20server-5865F2?logo=discord&logoColor=white" alt="Discord" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-AGPL--3.0-1677c5" alt="License AGPL-3.0" /></a>
  <a href="https://hub.docker.com/r/mickygx/curatorr"><img src="https://img.shields.io/badge/docker-mickygx%2Fcuratorr-1677c5?logo=docker&logoColor=white" alt="Docker Hub" /></a>
</p>
<p align="center">
  <a href="https://ko-fi.com/U7U61X81Z1" target="_blank"><img src="https://storage.ko-fi.com/cdn/kofi6.png?v=6" alt="Support me on Ko-fi" height="24" /></a>
  <a href="https://www.buymeacoffee.com/MickyGX"><img src="https://img.buymeacoffee.com/button-api/?text=Buy%20me%20a%20coffee&emoji=&slug=MickyGX&button_colour=FFDD00&font_colour=000000&font_family=Cookie&outline_colour=000000&coffee_colour=ffffff" alt="Buy Me a Coffee" height="24" /></a>
</p>
<hr />

Curatorr is a self-hosted Plex, Jellyfin, and Emby companion for playback tracking, smart playlist generation, artist discovery, and optional Lidarr automation.

## Explore the 1.0 preview

Curatorr 1.0 brings a refreshed interface, listening insights, Library and Discovery tabs, an illustrated playlist builder and Listening Room with Plex playback.

[Watch the 28-second promo](https://github.com/user-attachments/assets/b5f9356b-c23e-47df-a2c3-d37097205a41) · [Watch the full walkthrough](https://github.com/user-attachments/assets/de9fdaf1-a620-4336-ad87-006dd37267e8) · [Screenshot gallery](https://github.com/MickyGX/curatorr/wiki/1.0-Preview-Screenshots)

[![Explore Curatorr 1.0](https://raw.githubusercontent.com/MickyGX/curatorr/724e2afd85219862280e73d87c2dbfd47fa36157/docs/release/1.0-launch-pack/media/promo-poster.jpg)](https://github.com/user-attachments/assets/b5f9356b-c23e-47df-a2c3-d37097205a41)

Start with the [installation, backup and rollback guide](https://github.com/MickyGX/curatorr/wiki/1.0-Preview). Stable 0.1.123 includes in-app backup and restore. Back up before upgrading and retain the previous image with its matching data. The preview has a dedicated image; `latest` remains stable.

Browser playback requires your own Plex sign-in. Jellyfin, Emby and Navidrome retain their source-specific curation tools. Non-Plex browser playback and offline downloads are not included; direct slskd acquisition is experimental. The existing builder and Classic interface remain available. Classic changes the interface, not the database version.

[Report preview feedback](https://github.com/MickyGX/curatorr/issues) with the version, source, device/browser and reproduction steps.

## Stable interface

![Curatorr dashboard overview](docs/media/curatorr-dashboard.png)

## What It Does

- Tracks playback from Plex, Jellyfin, or Emby
- Adds Music Assistant plays through provider matching and per-listener mapping
- Builds per-user smart playlists from real listening behavior
- Supports personal playlists, blended playlists, Curatorr rotating playlists, and configurable Daily Mix
- Adds feature-driven playlist building with BPM, key, Camelot, energy, and danceability filters when analysis data is available
- Filters playlists by skip behaviour (using the smart playlist skip limit) and, on Plex, by each listener's own star rating
- Surfaces library-based suggestions and external discovery from Last.fm, with a free ListenBrainz fallback when no Last.fm key is available
- Integrates with Lidarr for optional add, queue, and progression workflows
- Supports Last.fm history/station features and ListenBrainz playlist suggestions on supported server paths
- Includes listening reports, reusable playlist templates, artwork controls, and M3U/M3U8 import with scheduled refresh
- Backs up every Curatorr playlist (smart rules, imported and static track lists, system playlist settings) to a file that can rebuild them on a new media server, keeps backup-only copies of Plex playlists, and exports M3U

## Media Server Support

- **Plex**: broadest feature set, including Plex SSO, Plex Home users, native Plex webhooks, optional Tautulli support, Daily Mix, Last.fm station playlists, ListenBrainz playlist suggestions, and Plex rating filters
- **Jellyfin**: native server login, library indexing, live playback tracking, smart playlists, personal playlists, blended playlists, discovery, and Lidarr automation
- **Emby**: native server login, library indexing, live playback tracking, smart playlists, personal playlists, blended playlists, discovery, and Lidarr automation

Current Plex-only features:

- Tautulli integration
- Daily Mix sync
- Last.fm station playlists
- ListenBrainz playlist suggestion sync
- Plex rating playlist filter
- Sonic ordering and loudness-aware sequencing

## Quick Start

Minimal Docker Compose example:

```yaml
services:
  curatorr:
    image: mickygx/curatorr:latest
    container_name: curatorr
    ports:
      - "7676:7676"
    environment:
      - CONFIG_PATH=/app/config/config.json
      - DATA_DIR=/app/data
      - BASE_URL=http://localhost:7676
      - TRUST_PROXY=true
      - TRUST_PROXY_HOPS=1
      - SESSION_SECRET=replace-this-with-a-random-secret
      - WEBHOOK_SECRET=replace-this-with-a-random-secret
    volumes:
      - ./config:/app/config
      - ./data:/app/data
      - ./data/icons/custom:/app/public/icons/custom
    network_mode: bridge
    restart: unless-stopped
```

Generate `SESSION_SECRET` and `WEBHOOK_SECRET` with:

```bash
openssl rand -hex 32
```

Start Curatorr with:

```bash
docker compose up -d
```

Then open `http://localhost:7676/wizard` and complete the setup wizard for Plex, Jellyfin, or Emby.

## Optional Features

Music Assistant 2.7+ can track plays alongside your primary media server and supply the Overview Now Playing fallback. Configure it in Settings after initial setup. See [Music Assistant](docs/wiki/Music-Assistant.md).

Curatorr supports an optional analyzer sidecar for `BPM`, `musical key`, `Camelot key`, `energy`, and `danceability` enrichment. For setup and workflow details, see [Track Analysis](docs/wiki/Track-Analysis.md).

Spotify support is optional and user-specific. Users can connect Spotify accounts to browse and import playlists after app-level credentials are configured on the Curatorr container. Owned Spotify playlists imported through the connected-account flow are the most reliable option, especially for larger playlists. Shared or public Spotify playlist URLs imported through the `URL` tab depend on whatever Spotify exposes on its public web pages, so some playlists may only preview or import part of the track list. If a shared/public playlist is incomplete, copy its tracks into a new playlist you own in Spotify and import that owned copy from the Spotify tab instead. For setup details, see [Spotify in Integrations](docs/wiki/Integrations.md#spotify).

TIDAL support is optional and user-specific. Users can connect TIDAL accounts to browse and import their own playlists after `TIDAL_CLIENT_ID` and `TIDAL_CLIENT_SECRET` are configured on the Curatorr container. Public TIDAL playlist links can also be imported from the `URL` tab without connecting an account. For setup details, see [TIDAL in Integrations](docs/wiki/Integrations.md#tidal).

YouTube playlist URL import is optional and server-level. Public YouTube playlists can be previewed and imported when `YOUTUBE_API_KEY` is configured on the Curatorr container. For setup details, see [Integrations](docs/wiki/Integrations.md#youtube).

## Documentation

For installation, setup, configuration, and troubleshooting:

- [GitHub Wiki](https://github.com/MickyGX/curatorr/wiki)
- [Wiki Home](docs/wiki/Home.md)
- [Quick Start](docs/wiki/Quick-Start.md)
- [Configuration](docs/wiki/Configuration.md)
- [Authentication and Roles](docs/wiki/Authentication-and-Roles.md)
- [Integrations](docs/wiki/Integrations.md)
- [Music Assistant](docs/wiki/Music-Assistant.md)
- [Overview](docs/wiki/Overview.md)
- [Listening Report](docs/wiki/Listening-Report.md)
- [Track Analysis](docs/wiki/Track-Analysis.md)
- [Artist Suggestions and Lidarr Activity](docs/wiki/Artist-Suggestions-and-Lidarr-Activity.md)
- [Discover](docs/wiki/Discover.md)
- [Smart Playlists](docs/wiki/Smart-Playlists.md)
- [Playlist Imports](docs/wiki/Playlist-Imports.md)
- [Playlist Backup and Restore](docs/wiki/Playlist-Backup.md)
- [History](docs/wiki/History.md)
- [Tracks](docs/wiki/Tracks.md)
- [Blend](docs/wiki/Blend.md)
- [User Profile](docs/wiki/User-Profile.md)
- [Troubleshooting](docs/wiki/Troubleshooting.md)
- [FAQ](docs/wiki/FAQ.md)

## Support

- [Discord](https://discord.gg/TvrxJWD4PK)
- [GitHub Discussions](https://github.com/MickyGX/curatorr/discussions)
- [GitHub Wiki](https://github.com/MickyGX/curatorr/wiki)

## Contributing

Bug reports, ideas, documentation fixes and pull requests are welcome. See [Contributing](CONTRIBUTING.md) for how to report a bug, set up a development copy and send a pull request.

## License

Curatorr is licensed under the [GNU Affero General Public License v3.0](LICENSE).
