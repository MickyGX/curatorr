# Integrations

Curatorr supports `Plex`, `Jellyfin`, and `Emby` as its primary media server.

## Plex

Curatorr uses Plex for:

- sign-in and Plex Home user selection
- music library indexing
- smart playlist creation and updates
- live playback webhooks when playback source is set to `Plex`
- optional Tautulli live playback or gap-fill support
- Plex-only generated playlist integrations like Last.fm stations, ListenBrainz playlist suggestions, Daily Mix, Curatorr rotating playlists, sonic ordering, and loudness-aware sequencing

### Plex setup

In `Settings -> Plex`:

1. Set local and/or remote Plex URL
2. Retrieve the Plex token
3. Retrieve the machine ID
4. Select the music libraries Curatorr should monitor
5. Save

You can also use `Refresh libraries` later if you add or remove Plex music libraries after initial setup.

### Plex webhook behavior

Curatorr can register the Plex webhook automatically from the wizard or Settings.

Plex is the recommended live playback source for most installs.

### Plex history sync

Webhooks only see live playback. Tracks played offline in Plexamp, from downloads, never reach Curatorr as they play. Plexamp reports them to Plex when it reconnects, and the **Plex History Sync** job reads Plex's play history and adds any plays Curatorr doesn't already have. It also catches plays a webhook missed while Curatorr was down.

- Runs every 6 hours by default and checks the last 7 days. Use **Backfill** on the job row to look back up to 365 days.
- Plays already recorded by a webhook, Tautulli, Last.fm or an earlier run are matched and skipped, so running it again is safe.
- Plex history has no listen time, so imported plays count as full listens. Start times are estimated from when Plex marked the track played.
- Only plays in the selected music libraries are imported. Plex only; Jellyfin and Emby keep no per-play history.

## Jellyfin

Jellyfin is supported as a primary Curatorr media server.

Curatorr uses Jellyfin for:

- native sign-in
- music library indexing
- live playback tracking through the Curatorr Jellyfin webhook and native session polling
- smart playlist creation and updates
- personal, blended, and rule-based playlist sync

### Jellyfin setup

In `Settings -> Jellyfin`:

1. Set the Jellyfin URL
2. Add the API key
3. Select the music libraries Curatorr should monitor
4. Save

Jellyfin does not use Tautulli inside Curatorr.

Curatorr sends the `Authorization: MediaBrowser …` header, so it works when legacy authorization is turned off in Jellyfin (`EnableLegacyAuthorization` set to `false` in `system.xml`, the default in newer releases). Before v0.1.117, Curatorr needed legacy authorization turned on: with it off, user lists, Jellyfin sign-in and listening history all failed.

## Emby

Emby is supported as a primary Curatorr media server.

Curatorr uses Emby for:

- native sign-in
- music library indexing
- live playback tracking through the Curatorr Emby webhook and native session polling
- smart playlist creation and updates
- personal, blended, and rule-based playlist sync

### Emby setup

In `Settings -> Emby`:

1. Set the Emby URL
2. Add the API key
3. Select the music libraries Curatorr should monitor
4. Save

Emby does not use Tautulli inside Curatorr.

## Tautulli

Tautulli is optional.

Curatorr uses Tautulli for either:

- optional live playback events, if playback source is set to `Tautulli`
- history backfill and repair through the Tautulli API

### Tautulli setup

In `Settings -> Tautulli`:

1. Set local and/or remote Tautulli URL
2. Add the API key
3. Save
4. Optionally click `Register webhook in Tautulli`

### Important distinctions

- Gap-fill/backfill only needs the URL and API key.
- The Tautulli webhook is only needed for live Tautulli playback ingestion.
- If playback source is still `Plex`, live Tautulli webhooks are ignored.

### Library filtering

Tautulli imports now respect the selected Plex music libraries:

- live webhooks from unselected libraries are ignored
- gap-fill rows from unselected libraries are ignored

Tautulli is Plex-only. It is not used on Jellyfin or Emby installs.

## Music Assistant

Curatorr can count listening on [Music Assistant](https://www.music-assistant.io/) players towards stats, skips and smart playlists. Music Assistant is an additional play source: plays are recorded alongside your primary Plex, Jellyfin or Emby source, not instead of it.

Available from **v0.1.100**. See the dedicated [Music Assistant guide](Music-Assistant.md) for screenshots, listener mapping, Now Playing, status counters, and troubleshooting.

Requirements:

- Music Assistant 2.7 or newer (2.7 added the authentication Curatorr uses)
- Music Assistant must include the same Plex, Jellyfin or Emby server that Curatorr uses as its primary source

### Music Assistant setup

1. In Music Assistant, open `Settings -> Profile -> Long-lived access tokens` and create a token. Sign in as an admin, so Curatorr can list Music Assistant users.
2. In Curatorr, open `Settings -> Music Assistant`.
3. Enter the server URL, for example `http://192.168.1.10:8095`. If Music Assistant runs as a Home Assistant app, use the host address with port `8095`, not the Home Assistant sidebar link.
4. Paste the token and select `Test connection`.
5. Pick the Music Assistant provider that serves your Curatorr library.
6. Map each Music Assistant user to a Curatorr listener. Unmapped users are ignored.
7. Optionally choose a listener for plays with no Music Assistant user, such as playback started by a Home Assistant automation.
8. Turn on `Track plays from Music Assistant` and save.

### How Music Assistant plays are counted

- A play is recorded when a track finishes, is skipped, or is stopped. The usual skip threshold applies.
- Pausing and resuming a track keeps it as one play. A skip is confirmed about a minute after playback stops, so a short pause isn't counted as a skip.
- Tracks are matched to your library through the Music Assistant provider, then by MusicBrainz recording ID, then by artist and title.
- Unmatched tracks can still count towards the artist, but do not add a library track. A streaming-provider track can match an existing local recording through its metadata.
- Music Assistant's Plex streams do not normally appear as Plex/Tautulli playback sessions. Keep your primary source configured as before.
- The settings page shows token expiry. Renew the token before that date; the tested MA 2.10 setup issues one-year tokens.
- Now Playing falls back to the listener's MA queue when there is no matching primary media-server session.
- Curatorr continues exporting playlists to the primary media server; Plex playlists are available in MA through its Plex provider.

## Last.fm

Last.fm is optional and is used in two separate ways.

### Shared Last.fm API key

Configured in `Settings -> Discovery`.

Since 1 December 2026, Last.fm only issues and honours API keys for accounts with a Last.fm Pro subscription. A key on a free account stops working until its owner subscribes. Only the admin who owns the key needs Pro; users who just enter a Last.fm username do not.

This key powers:

- Trending Artists
- Trending Tracks
- Because You Like
- Last.fm similar-artist suggestions in the Artist Pipeline
- Last.fm History Sync, Full-History Backfill and Tag Sync
- Loved and Top Tracks imports and their synced playlists

Recommended, Mix, Library and Neighbours imports do not use the API key and keep working without it.

If Last.fm rejects the key, Curatorr says so in the job logs and stops calling Last.fm for 30 minutes. Existing artist tags and synced playlists are left as they are. Saving the Discovery settings clears the pause so a new key is tried straight away.

### ListenBrainz fallback for discovery

When there is no Last.fm key, or Last.fm rejects or can't be reached with the key, the Discover carousels and the Artist Pipeline use free ListenBrainz data instead. No account or token is needed.

- **Trending Artists / Tracks:** ListenBrainz's most-played artists and tracks of the past week. These are worldwide; the Region setting only applies to Last.fm charts.
- **Because You Like** and **Artist Pipeline** similar-artist suggestions: the ListenBrainz similar-artists dataset. Curatorr looks up your top artists on MusicBrainz to find their IDs (one request a second, cached for 30 days), so the first load after a restart can take a few seconds.

Carousels using ListenBrainz are labelled "via ListenBrainz", and Artist Pipeline suggestions show the ListenBrainz icon instead of the Last.fm one. Last.fm tag enrichment, History Sync, Backfill, Tag Sync and Loved/Top Tracks imports have no ListenBrainz equivalent and still need a working Last.fm key.

The fallback is on by default. Turn off **Use ListenBrainz when Last.fm is unavailable** in `Settings -> Discovery` to stop it; with that off and no key, the carousels are hidden.

### Per-user Last.fm account features

Configured in `User Profile`.

Users can set:

- Last.fm username
- full-history backfill controls

For playlists, use **Playlists → Import playlist → Last.fm** to choose Recommended, Mix, Library, Neighbours, Loved, or Top Tracks and its period. See [Playlist Imports](Playlist-Imports.md). These playlist selections are separate from Last.fm history sync.

Last.fm history sync is not a replacement for webhook playback tracking. It is best used as historical backfill or as a supplement.

## Spotify

Spotify is optional and user-specific.

Current support is for:

- connecting a Spotify account from `User Profile`
- browsing owned Spotify playlists
- importing Spotify playlists into Curatorr as managed custom playlists
- refreshing imported Spotify playlists against the current library

Important restrictions:

- The connected-account Spotify tab is intended for playlists owned by the connected Spotify user and is the most reliable import path for larger playlists.
- Shared or public Spotify playlist URLs from the `URL` tab rely on Spotify's public web pages, not full authenticated playlist access, so Spotify may expose only part of the playlist to Curatorr.
- If a shared/public playlist does not show all expected tracks, copy its contents into a new playlist you own in Spotify, then import that owned playlist from the Spotify tab instead of the URL tab.

**Spotify Premium requirements:**

- Importing personal/private Spotify playlists via the connected-account tab requires **Spotify Premium** on the connecting user's account.
- Public playlist import via the `URL` tab does **not** require Premium.
- The Spotify account used to create the Developer App (`SPOTIFY_CLIENT_ID`/`SPOTIFY_CLIENT_SECRET`) must also have an active Premium subscription — this is a Spotify platform restriction for apps in Development mode. If you see the error `Active premium subscription required for the owner of the app`, the fix is on the Developer App owner's account, not the Curatorr user account.

Spotify requires app-level credentials on the Curatorr container:

- `SPOTIFY_CLIENT_ID`
- `SPOTIFY_CLIENT_SECRET`

### Spotify app setup

1. Go to the [Spotify Developer Dashboard](https://developer.spotify.com/dashboard).
2. Sign in with a Spotify account.
3. Click `Create app`.
4. Give it a name and description, then select `Web API`.
5. Open the app settings.
6. Add a redirect URI that matches your Curatorr base URL.
7. Save the app settings.
8. Copy the `Client ID` into `SPOTIFY_CLIENT_ID`.
9. Click `View client secret` and copy that value into `SPOTIFY_CLIENT_SECRET`.

The Spotify developer app must also include a redirect URI that matches your Curatorr base
URL, for example:

- `http://localhost:7676/user-settings/spotify/callback`
- `https://curatorr.example.com/user-settings/spotify/callback`

These credentials identify the Curatorr app, not a single Spotify account. Each Curatorr
user still connects their own Spotify account separately through OAuth.

## TIDAL

TIDAL is optional and user-specific.

Current support is for:

- connecting a TIDAL account from `User Profile`
- browsing TIDAL playlists owned by the connected account from the Playlists page `TIDAL` tab
- importing public TIDAL playlist links from the `URL` tab, with or without a connected account
- importing matched tracks into Curatorr as managed custom playlists
- refreshing imported TIDAL playlists against the current library

Notes:

- Only tracks are imported. Videos in a TIDAL playlist are skipped.
- Private playlists can only be read through the account that owns them. Public playlist links
  fall back to the app credentials, so they work for users who have not connected TIDAL.
- Bidirectional sync and playback from TIDAL are not supported.

TIDAL requires app-level credentials on the Curatorr container:

- `TIDAL_CLIENT_ID`
- `TIDAL_CLIENT_SECRET`
- `TIDAL_COUNTRY_CODE` (optional, default `US`): catalog region used when reading public
  playlists without a connected account. Connected accounts use their own country.

### TIDAL app setup

1. Go to the [TIDAL Developer Dashboard](https://developer.tidal.com/dashboard).
2. Sign in with a TIDAL account and create an app.
3. Enable the `playlists.read` and `user.read` scopes for the app.
4. Add a redirect URI that matches your Curatorr base URL, for example:
   - `http://localhost:7676/user-settings/tidal/callback`
   - `https://curatorr.example.com/user-settings/tidal/callback`
5. Copy the `Client ID` into `TIDAL_CLIENT_ID` and the `Client Secret` into `TIDAL_CLIENT_SECRET`.

As with Spotify, these credentials identify the Curatorr app. Each Curatorr user connects
their own TIDAL account separately through OAuth.

## YouTube

YouTube playlist URL import is optional and server-level.

Current support is for:

- previewing public YouTube playlists from the Playlists page URL import tab
- importing matched tracks from public YouTube playlists into Curatorr as managed custom playlists
- refreshing imported YouTube playlists against the current library

YouTube requires a container-level API key:

- `YOUTUBE_API_KEY`

### YouTube API setup

1. Go to the [Google Cloud Console](https://console.cloud.google.com/).
2. Create or select a project.
3. Enable `YouTube Data API v3`.
4. Create an API key credential.
5. Put that key into `YOUTUBE_API_KEY` on the Curatorr container.

Unlike Spotify, YouTube playlist URL import does not require each Curatorr user to connect a personal YouTube account. It works against public playlist metadata exposed by the YouTube Data API.

## ListenBrainz

ListenBrainz is optional and user-specific.

Set the account username and optional token in `User Profile`, then choose playlist suggestions from **Playlists → Import playlist → ListenBrainz** on supported Plex installs:

- Daily Jams
- Weekly Jams
- Weekly Exploration

Matching prefers MusicBrainz recording MBIDs when ListenBrainz provides them, and falls back to artist + track-title matching when it does not. This does not currently import ListenBrainz listening history.

Logging is available under the `ListenBrainz` filter in the Curatorr log view.

ListenBrainz playlist sync is currently Plex-only.

## Track analysis import

Track analysis is optional.

Curatorr can enrich tracks with:

- BPM
- musical key
- Camelot key
- energy
- danceability

Curatorr supports two analysis paths from `Settings -> General -> Track Analysis Import`:

- `Analyzer sidecar`
- `Custom command`

The recommended Docker deployment is the sidecar. It keeps Python audio-analysis dependencies out of the main app container while letting Curatorr run analysis automatically through `Track Analysis Pipeline`.

Minimal same-stack example:

```yaml
  curatorr_analyzer:
    image: mickygx/curatorr-analyzer:latest
    container_name: curatorr_analyzer
    depends_on:
      - curatorr
    environment:
      - PORT=8765
    volumes:
      - ./data:/app/data
      # Mount your music library at the same absolute path Plex reports for track files.
      # - /path/to/music:/media/music:ro
    network_mode: "service:curatorr"
    restart: unless-stopped
```

Sidecar mode should normally use:

- `Analyzer sidecar URL`: `http://127.0.0.1:8765`
- `Feature manifest path`: `/app/data/track-features.json`
- `Analyzer results path`: `/app/data/track-features.results.json`

Curatorr also ships with an export helper so external analyzers can work from Curatorr's library data:

```bash
node scripts/export-track-feature-template.mjs
```

In Docker, run it inside the container with `docker exec -w /app curatorr node scripts/export-track-feature-template.mjs`.

Important behavior:

- BPM/key-driven presets and numeric feature filters ignore tracks that do not have the required analysis data yet.
- `Track Analysis Pipeline` runs in chunks and imports results as chunks complete.
- If a run is interrupted, the next run starts again from chunk `1` of the remaining missing-track set, not from the whole library.

Full workflow details are documented in [Track Analysis](Track-Analysis.md).

## M3U and M3U8

Upload a playlist file from **Playlists → Import playlist → M3U**. Curatorr matches file paths and metadata to the local library, retains missing entries, and stores the uploaded source for later refresh. Daily, weekly, and monthly auto-refresh are available from v0.1.98. See [Playlist Imports](Playlist-Imports.md).

## Lidarr

Lidarr is optional.

When enabled, Curatorr can:

- add artists to Lidarr
- choose a starter album
- queue search commands
- retry and fall back to release grabs when searches fail
- progressively unlock more albums as engagement improves

Weekly quotas can be configured per role, and the app also supports automatic-add quotas for eligible users.

## Feature gaps on Jellyfin and Emby

Core playback tracking, artist scoring, smart playlists, personal playlists, blended playlists, discovery, and Lidarr automation are supported.

The main Plex-only gaps at the moment are:

- Tautulli integration
- Daily Mix sync
- Last.fm station playlists
- ListenBrainz playlist suggestion sync
- Sonic ordering and loudness-aware sequencing


## Navidrome

Select **Navidrome** in server setup and enter the server URL and a Navidrome administrator account. Select the music folders to index. Update the connection and selected folders under **Settings → Navidrome**.

Users sign in with their own Navidrome username and password. Curatorr stores a reusable salted Subsonic credential, not the password. Each user must sign in once before scheduled playlists can be written to their own account. Treat the Curatorr config and its backups as secrets; revoking/changing the account password requires signing in again.

Library indexing, smart/global/personal/imported playlist sync and playback polling use OpenSubsonic. Playback is approximate: getNowPlaying has no reliable pause/seek position, and clients must report now-playing activity to Navidrome. No webhook is required. Plex-only features, including Tautulli, Plex Home, sonic ordering and Plex Daily Mix, remain unavailable. Use HTTPS when reaching Navidrome over an untrusted network. Automated tests use simulated responses; authentication, indexing, playlist ownership/replacement and now-playing were also checked against a disposable Navidrome 0.65 instance. This is initial support, with approximate playback tracking rather than exact pause/seek history.
