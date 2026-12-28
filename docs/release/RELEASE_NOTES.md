# Release Notes

## v0.1.126 (2026-12-28)

- Restored Settings and long-page scrolling in desktop iframes, preserving Launcharr and narrow-screen layouts (#235, #236).
- Fixed embedded Plex login completion after Home profile selection, including slow logins and disconnected popups (#234, #238).
- Fixed custom playlist cover uploads for Plexamp and TV clients (#231, #237).
- Added administrator defaults for Plex system playlist covers, with personal custom and preserved covers taking precedence (#224, #239).

[Full release notes](releases/v0.1.126.md) · [Announcement draft](releases/v0.1.126-announcement.md)

## v0.1.125 (2026-12-24)

- Improved YouTube imports to prefer an artist named in the video title over the uploader, building on the v0.1.124 matching fix (#221, #225).
- Preserved featured and joint credits on Topic uploads without confusing remaster suffixes with artist names.
- Kept colon-separated artist/title metadata consistent when saving missing tracks.

[Full release notes](releases/v0.1.125.md) · [Announcement draft](releases/v0.1.125-announcement.md)

## v0.1.124 (2026-12-23)

- Fixed YouTube imports matching a different artist's song with the same title (#221).
- Fixed scheduled global imported playlist refreshes leaving recipients' copies stale (#222).
- Preserved each listener's Plex playlist ID when renaming and sharing global playlists again (#223).

[Full release notes](releases/v0.1.124.md) · [Announcement draft](releases/v0.1.124-announcement.md)

## v0.1.123 (2026-12-23)

- Added administrator-only full installation backup and restore, including upload inspection and a retained recovery copy.
- Updated semver and enforced LF Docker entrypoint line endings for Windows checkouts.
- Prepared guidance for the optional 1.0 preview. No preview image is published yet.

[Full release notes](releases/v0.1.123.md) · [Announcement draft](releases/v0.1.123-announcement.md)

## v0.1.122 (2026-12-21)

- Added initial Navidrome support through OpenSubsonic, including library indexing, account sign-in, playlist sync and playback polling (#26).
- Fixed DJ Flow playlist ordering blocking the server on large libraries, keeping the UI and health checks responsive.
- Clarified setup: each instance uses one primary media server. Another source needs a separate instance with its own configuration and data folders.

## v0.1.121 (2026-12-20)

- Added saved/favourited TIDAL playlists alongside owned playlists in the import list (#200).
- Added a Refresh TIDAL Playlists button to fetch newly added playlists without reopening the dialog.
- Added collection.read consent, current cursor-link pagination and clear fallback guidance when saved playlists are unavailable.
- Existing connections retain their granted permissions when refreshing tokens. Reconnect TIDAL to grant saved-playlist access.
- Thanks to @Tubeman-cell for the suggestion.

## v0.1.120 (2026-12-20)

- Fixed Jellyfin playlist sync appending tracks when reading or clearing existing entries failed, causing duplicates to accumulate (#213).
- Read all playlist entry pages with the user ID and remove entries in bounded batches before adding replacement tracks.
- Added regression coverage for repeated syncs and read/delete failures. All 477 tests passed on Windows and Linux CI.
- Thanks to @ma-juqkey for reporting the issue.

## v0.1.119 (2026-12-15)

- Fixed the playlist watch folder marking playlist files as missing when the folder holds more than 1,000 of them. A scan stopped listing files at 1,000, and every tracked file past that point was marked **Source file is missing**. With **Delete playlists whose file is removed** turned on, those playlists could have been deleted. A scan now handles up to 10,000 files, and a file is only marked missing once Curatorr has checked that it is really gone.
- Curatorr no longer deletes watch-folder playlists after an incomplete scan: when the file limit is reached, a folder can't be read, the folder comes back empty, or it disappears during the scan. The scan result in Settings now says when the limit was reached or a folder couldn't be read.
- Added regression coverage for the file limit, unreadable folders and empty watch folders.
- Thanks to @Tubeman-cell (#211) for the report.

## v0.1.118 (2026-12-11)

- **Security:** Updated the web server's dependencies to fix one critical and several denial-of-service vulnerabilities reported by Docker Hub's image scan. The critical one (proxy-addr) could let someone fake their IP address when Curatorr runs behind a reverse proxy with `TRUST_PROXY` turned on. The others could let anyone who can reach Curatorr slow it down or stop it responding.
- **Security:** Removed npm from the Docker image. Curatorr now starts with `node src/index.js` directly, so the outdated packages bundled inside npm are no longer in the image. The image now scans with no known vulnerabilities, and Curatorr shuts down cleanly when the container stops.
- Added a license file, a contributing guide, a code of conduct, a security policy, and issue and pull request templates. Security problems can now be reported privately through GitHub.

## v0.1.117 (2026-12-11)

- Fixed the Master Track Cache refresh failing on large Plex music libraries. Curatorr now fetches tracks in pages of 1,000, retries a page when Plex drops the connection or returns a server error, and splits large database lookups so they stay within SQLite's limits.
- Fixed M3U imports matching the wrong track when several files share a filename. A filename match now has to agree with the artist or album folders in the playlist path. A new **Match full file paths only** option for the playlist watch folder matches a track with a full path only to that exact file.
- Fixed Jellyfin integration breaking when legacy authorization is turned off, the default in newer Jellyfin releases. Curatorr now sends the modern `Authorization: MediaBrowser` header, so user lists, Jellyfin sign-in and listening history work again.
- Fixed missing YouTube playlist tracks never reaching Lidarr. Curatorr sent the YouTube channel name as the artist, and Lidarr then added the wrong artist or nothing. It now reads the artist from the video title, cleans up channel names such as "Artist - Topic" and "ArtistVEVO", and no longer falls back to Lidarr's first search result when no artist matches.
- Added a **Missing** page that lists the missing tracks from all your imported playlists with their Lidarr status. Filter, sort and select tracks to add them to the Lidarr queue, retry, force a search, or rematch them against your library. Imported playlists show the same status on each missing track.
- Added a **Requests** page for open Lidarr requests, including failed ones, with retry, force search and remove for one request or several at once. It replaces the Lidarr Requests section on Discover.
- Added regression coverage for large libraries, M3U path matching, Jellyfin authorization, YouTube artist parsing and missing-track status.
- Thanks to @Tubeman-cell (#208) and @ma-juqkey (#207) for the reports.

## v0.1.116 (2026-11-28)

- Prepared for Last.fm's change on 1 December 2026, when Last.fm API keys start needing a Last.fm Pro subscription. If Last.fm rejects your key, Curatorr now says so on the Discover page and in the job logs, and pauses Last.fm calls for 30 minutes instead of retrying on every run.
- Fixed Last.fm Tag Sync erasing every artist's stored tags when Last.fm returns an error, and fixed synced Loved and Top Tracks playlists being emptied by a Last.fm error.
- Added a free ListenBrainz fallback for discovery. With no working Last.fm key, Trending Artists, Trending Tracks, Because You Like and the Artist Pipeline's similar-artist suggestions use ListenBrainz instead. It is on by default and can be turned off in **Settings → Discovery**.
- Added **Leave out tracks I keep skipping** to the playlist builder. It uses the same skip limit as the smart playlists, so one skip no longer removes a track, and it also leaves out tracks you excluded on the Tracks page.
- Added a **Your Plex rating** filter to the playlist builder: include or exclude 1★ to 5★ or Unrated, using each listener's own Plex ratings, including Plexamp likes and dislikes. A new **Plex Rating Sync** job reads the ratings, and rating changes arrive straight away through the Plex webhook.
- Added regression coverage for Last.fm errors, the ListenBrainz fallback, the skip-limit rule, rating filters and the rating sync.
- Thanks to @mrain1p (#205) and @drchino (#203, #204) for the reports.

## v0.1.115 (2026-11-14)

- Fixed the Daily Mix bringing back the same favourite songs every other day. The mix only remembered yesterday's tracks, so your most-played favourites returned as soon as they had sat out one day. Curatorr now keeps a history of each day's mix and leaves a favourite out for 7 days after it appears, so far more of your favourites get a turn.
- Added two Daily Mix settings in **Settings → Daily Mix**: **Don't repeat favourites within (days)** (default 7) and **Don't repeat other tracks within (days)** (default 3, for suggested and fresh tracks). Set both to 0 for the old behaviour. If there aren't enough tracks to fill the mix, the ones that appeared longest ago are reused first.
- Play counts now count for less when picking favourites, so the daily shuffle can change which favourites make the mix.
- Renamed the **Repeat cooldown** setting for the Daily Mix and Curatorr playlist to **Recently played cooldown**. It still makes tracks you've just listened to less likely to be picked.
- Added regression coverage for the repeat windows, filling the mix on small libraries and the mix history.

## v0.1.114 (2026-11-14)

- Fixed Lidarr auto-add never requesting artists for the setup admin when their Curatorr username matches their Plex username. Background jobs mistook the Plex account for the local setup account and skipped it without logging anything. Suggestions were still generated and manual adds still worked. Failed-request retries, suggestion rebuilds and Blend playlist syncs skipped the same account and now include it again.
- Fixed the "What's new" pop-up splitting nested release-note bullets into separate highlights. Each highlight now reads as one complete item.
- Added regression coverage for the setup admin and Plex username overlap and for the release highlights parser.
- Thanks to @drchino (#199) for the report and diagnosis.

## v0.1.113 (2026-11-06)

- Fixed the Playlists page taking over a minute to load on very large libraries. The genre, mood, tag, decade and folder lists in the playlist builder were rebuilt from the whole library on every visit. They are now built in the background and reused until the library changes. Settings → Global Playlists uses the same lists and also loads faster.
- On most libraries the lists are still up to date on every visit. On very large libraries the page shows the previous lists while new ones are built. Straight after a restart, it shows a notice asking you to reload in a few minutes.
- The Plex playlist artwork lookup now gives up after 8 seconds, so a slow Plex server no longer holds up the Playlists page or the dashboard.
- Added regression coverage for the cached lists, background rebuilds and refreshes after library changes.
- Thanks to @gbedard-creator (#196) for the report, profiling and a patch to start from.

## v0.1.112 (2026-11-04)

- **Security:** Fixed the setup wizard staying open after setup. Anyone who could reach Curatorr could create an admin account or send the saved Plex token to another server. Wizard steps now close once setup is complete, and need the admin's login before then. Upgrade promptly if Curatorr is reachable from outside your home network.
- Fixed Jellyfin and Emby webhooks being rejected with a 403 before their key was checked. Playback tracking fell back to polling.
- Artwork images and the system log now need a login, and the log is limited to admins and co-admins. Page data is now escaped so metadata can't break page scripts.
- A damaged `config.json` is no longer replaced with default settings. Curatorr keeps using the last settings that loaded and saves a copy of the damaged file. `config.json` is now readable by its owner only.
- Playlist dialogs close with Escape and keep keyboard focus inside. The smart playlist builder asks before discarding unsaved changes.
- Browser pop-ups are replaced with themed confirm dialogs and notifications. Bulk delete now reports playlists it could not delete.
- Fixed unstyled buttons in Settings. Logs and About moved to the end of the tab bar, tabs work with the arrow keys, and each tab has its own link.
- Added regression coverage for the wizard, webhook, artwork, log and config fixes.

## v0.1.111 (2026-11-04)

- Fixed the built-in analyzer skipping every `.m4a` (AAC/ALAC) track as unreadable. Newer analyzer images ship librosa 1.0, which can no longer open these files, so the analyzer now decodes them with ffmpeg instead. Skipped tracks are picked up on the next analyzer run. Requires the updated analyzer image.
- Fixed TIDAL mix import failing at preview with "Enter a valid TIDAL playlist or mix URL, or a playlist id." for every `tidal.com/mix/...` link.
- Added regression coverage for the ffmpeg fallback and for TIDAL mix links pasted into the import dialog.
- Thanks to @JesusMacabee (#193) and @Tubeman-cell (#180) for the reports and investigation.

## v0.1.110 (2026-11-03)

- Added **Plex History Sync**, which picks up plays Curatorr missed, including tracks played offline in Plexamp. Plexamp reports offline plays to Plex when it reconnects, but no webhook fires and Tautulli never sees them, so they were not counted before.
- The job reads Plex's own play history every 6 hours and adds plays Curatorr doesn't already have. Plays it already has are never added twice, and entries Plex logs twice are counted once.
- A **Backfill** control on the job row looks further back, up to 365 days, to recover older offline plays.
- Plex history has no listen time, so these plays count as full listens, like Last.fm scrobbles. Plex only; Jellyfin and Emby have no per-play history.
- Added regression coverage for Plex history matching, duplicates, back-to-back repeats and plays still in progress.

## v0.1.109 (2026-11-01)

- Added combined playlists. Choose **Combined** in the playlist wizard to build one playlist from two or more of your existing playlists, for example your newest tracks and your most played. Their tracks are pooled without duplicates, then sorted and capped like any playlist.
- Added password sign-in for Plex accounts. A Plex user can set a password in **User Profile** as a fallback for networks that block Plex sign-in, such as a work VPN. It opens the same account with the same role. Admins can see and remove it in **Settings → Users**.
- Reorganised **Settings → Jobs** into groups (Library, Listening history, Track metadata and analysis, Discovery and Lidarr, Playlists) with compact rows. Added **Run all jobs** and **Run group**, which run jobs one at a time in a sensible order.
- Jobs for integrations that are not set up are marked **Not configured** and skipped by Run all.
- Added experimental TIDAL mix import. Paste a `tidal.com/mix/...` link into the URL tab of the import dialog.
- Renamed the Rotating Playlist Sync job to Daily Mix and Curatorr Playlist Sync.
- Added regression coverage for combined playlists, password sign-in, job groups and run sequences, and TIDAL mix links.

## v0.1.108 (2026-11-01)

- Sped up the Overview, Discover, History and Report pages on large libraries. On a library of about 385,000 tracks, Discover went from about 6 seconds to under 0.1 seconds, and Overview from about 6 seconds to about 1 second. Results are unchanged.
- Other requests no longer stall behind these pages while they load.
- Added database indexes for case-insensitive artist and album lookups and for playlist track lookups. They are created automatically on the first start.
- Thanks to @quinneydavid for the contribution (#183).

## v0.1.107 (2026-11-01)

- Added a list view to the Playlists page, with search, sorting by name, tracks, missing or updated, and 25, 50 or 100 playlists per page. The search box also filters the cards view.
- Added bulk auto-refresh for imported playlists: a default period for new imports (with its own setting for the watch folder), **Auto-refresh** for selected playlists, and a **Refresh all imported** button. Refreshes run 25 at a time so large libraries are spread out.
- Fixed the Daily Mix collapsing to a few tracks on new libraries and barely changing on established ones. It now fills to its full size, rotates daily, and avoids the previous day's tracks.
- Fixed the Tautulli **Register** button registering `http://localhost:7676` when no Curatorr URL was saved. Registering again now replaces the old localhost notifier.
- Fixed Tautulli gap-fill skipping every play when specific Plex libraries were selected, and added a manual **Backfill history** option (1 to 365 days) to recover longer gaps.
- The app image now requires Node 24.22.1 or newer, which patches CVE-2026-111497.
- Added regression coverage for the Daily Mix, Tautulli registration and backfill, and bulk imported playlist refreshes.

## v0.1.106 (2026-10-04)

- Added a playlist watch folder. Admins set a folder in **Settings → Playlists → Playlist Watch Folder**, and Curatorr imports every `.m3u`/`.m3u8` file in it as a playlist, refreshes playlists whose file changes, and skips unchanged files.
- An image with the same base name as a playlist file (`.jpg`, `.png` or `.webp`, up to 5 MB) is applied as the playlist artwork on Plex.
- Watch-folder playlists belong to one admin-chosen user and can be shared as global playlists. A playlist whose file is removed is kept and marked as missing its source, or deleted if that option is on.
- Added a **Playlist Watch Folder** job, every 15 minutes by default, with a **Scan now** button and a per-file status list in the settings card.
- Fixed TIDAL playlist previews and imports failing with "includeLinkage requires INTERNAL access tier" for normal TIDAL developer apps.
- Added regression coverage for watch-folder imports, refreshes, artwork, removal, and the TIDAL playlist request.

## v0.1.105 (2026-10-03)

- Added playlist backup and restore. **Playlists → Back up and restore playlists** exports a `.curatorr.json` file with smart playlist rules, global playlists, imported and static track lists, artwork, and optional system playlist settings. Restoring it rebuilds the playlists against the current library, on the same server or a new one.
- Playlist cards can export a single playlist as a backup or as M3U, and selected cards can be exported together.
- Added backups of Plex playlists that Curatorr doesn't manage. Curatorr keeps a copy without adding it to Plex, refreshes it weekly, and can restore it to Plex from its card.
- Fixed master track cache refreshes deleting playlist tracks whose Plex IDs changed after a Plex rebuild or reinstall. Tracks are now re-matched by file path, MusicBrainz ID, or artist and title. Tracks confirmed gone move to the missing list.
- Fixed **Refresh import** failing when an imported Plex playlist no longer exists. It now rebuilds from Curatorr's stored tracks and never reads a different playlist that reuses the old ID.
- Added regression coverage for track re-matching, backup export and restore, Plex playlist backups, and refreshing from stored tracks.

## v0.1.104 (2026-10-03)

- Added a Play count filter to smart playlists. In the wizard's content filters, set **At least** and/or **At most** to keep only tracks the listener has played that many times in Curatorr.
- Combined with the Last played filter, a play count sort, and a track cap, this can build "rediscover old favourites" playlists, such as tracks played 10+ times but not in the last 120 days.
- The filter applies to playlist builds, the wizard preview, and blended playlists. Admin global playlists accept it too.
- Added regression coverage for minimum, maximum, and combined play count and last-played rules.

## v0.1.103 (2026-10-03)

- Added TIDAL playlist import. Users can connect a TIDAL account in User Profile, browse their own playlists from a new TIDAL tab in the import dialog, preview local matches, and import them as managed custom playlists with manual or scheduled refresh.
- Public TIDAL playlist links can be imported from the URL tab, including by users who have not connected TIDAL. Only tracks are imported; videos are skipped.
- TIDAL is enabled with `TIDAL_CLIENT_ID` and `TIDAL_CLIENT_SECRET` on the container, plus an optional `TIDAL_COUNTRY_CODE`.
- Fixed changing a local account password from User Profile, and adding local users from Settings → Users, failing with an HTTP 500 error (`crypto.randomBytes is not a function`).
- Added regression coverage for local password changes, local user creation, the TIDAL client, and TIDAL account connection and import.

## v0.1.102 (2026-09-27)

- Fixed Plex playlist rebuilds failing on rejected batches containing missing tracks or music IDs reassigned to non-music items after a Plex database repair. Curatorr isolates the rejected items, confirms they are unavailable, and continues with valid tracks.
- Shared playlist recovery and count verification with legacy smart playlist rebuilds. Refreshing a stale Plex server identifier no longer clears successfully added batches again.
- Fixed Master Track Cache Refresh failures being reported as successful in Jobs and the manual refresh API.
- Failed HTTP requests, invalid track counts, and incomplete Plex library pages now stop cache refresh before stale-entry cleanup. Track-page requests also have a 60-second timeout.
- Added regression coverage for reassigned Plex IDs, playlist recovery, refresh failure reporting, and safe cache cleanup.

## v0.1.101 (2026-09-27)

- Refreshed Curatorr branding with a new app icon across navigation, favicons, setup screens, avatar fallbacks, and the installed web app.
- Added the full Curatorr logo to Plex, Jellyfin, and Emby sign-in pages, with a subtle glow and responsive sizing.
- Fixed sign-in pages clipping content on shorter screens by allowing vertical scrolling.
- Updated the service worker cache for the new icon and removed obsolete asset entries.
- Refreshed the README, wiki, and screenshots, including guides for Music Assistant, Overview, Listening Report, and playlist imports. Added a local demo environment for documentation screenshots.

## v0.1.100 (2026-09-27)

- Added Music Assistant (2.7+) as an additional play source. Curatorr connects over Music Assistant's WebSocket API and records plays from any Music Assistant player alongside Plex, Jellyfin or Emby, with the usual skip threshold. Pause/resume stays one play, and repeats count separately.
- Music Assistant tracks are matched to the library through the Music Assistant provider mapping, then MusicBrainz recording ID, then artist and title. Unmatched tracks still credit the artist.
- New Settings → Music Assistant tab (admins only): server URL, token (never shown after saving), connection test, Music Assistant user → Curatorr listener mapping, a default listener for plays without a user, and live status.
- The Overview Now Playing card falls back to the listener's Music Assistant queue when no media server session is playing.
- Play recording for all sources now goes through a shared recorder. Plex, Tautulli, Jellyfin and Emby behaviour is unchanged.
- Added tests for the Music Assistant client, play detection (replaying captured Music Assistant 2.10 events), library matching, recording, settings and the Now Playing fallback.

## v0.1.99 (2026-09-26)

- Fixed the Overview Now Playing card showing the all-time top track's play count instead of the playing track's. The now-playing API now returns the user's non-skip play count for the current track, and the card shows "First play" when there is none.
- Fixed Now Playing album artwork on Jellyfin and Emby, which was being routed through the Plex art proxy and always failed to load.
- Now Playing artwork falls back to the music icon when it cannot load, instead of a broken image or the top track's cover.
- Fixed Spotify, Last.fm, ListenBrainz, and M3U imports matching a same-titled song by a different artist (usually a cover) when the original artist was not in the library. Tracks that name an artist now stay unmatched unless a library track shares one of their artists.
- Import matching now tries every listed artist, ignores a leading "The", treats `&` and `+` as "and", and recognises joint credits such as "Jacob Collier, Shawn Mendes".
- Added regression coverage for the Now Playing play count and for import artist matching.

## v0.1.98 (2026-09-13)

- Fixed M3U/M3U8 auto-refresh being locked to Disabled in both the imported playlist editor and settings API. Daily, weekly, and monthly schedules now re-match the stored upload against the current master track cache.
- Fixed M3U playlists being classified as personal playlists instead of appearing under the Imported filter, while preserving global playlist visibility.
- Added regression coverage for manual and scheduled M3U refresh, newly available tracks returning in source order, and preservation of playlist identity, name, stored source, and artwork settings.

## v0.1.97 (2026-09-06)

- Fixed M3U/M3U8 imported playlists so Curatorr stores the uploaded playlist source and can refresh the import later from the Playlists page.
- Added database migration support for stored M3U source content and filenames, preserving existing imported playlist metadata while enabling refresh for new M3U imports.
- Restored M3U imported playlists to the same **Refresh import** action path used by other imported sources, with regression coverage proving import, refresh, track order, and Plex playlist replacement work together.
- Fixed Tautulli Gap-Fill history requests to send the `after` filter as a `YYYY-MM-DD` date, matching Tautulli's expected API format.
- Capped built-in analyzer audio decoding to 180 seconds by default, with sidecar/API overrides and regression coverage, so very long DJ mixes or audiobook-length files no longer force the analyzer to load hours of audio into memory.
- Documented the Music Assistant/Plex Connect playback-tracking investigation and a proposed Curatorr-side integration path for future work.

## v0.1.96 (2026-08-21)

- Fixed Lidarr artist adds when the monitoring mode is set to `new`: Curatorr now keeps `monitorNewItems: "new"` for Lidarr's new-item enum while mapping `addOptions.monitor` to `none`, avoiding the invalid `MonitorTypes` payload that made Lidarr reject every artist add.
- Tightened the Lidarr add-payload regression test mock so future enum mismatches fail locally with Lidarr's real 400-style response instead of being accepted by a permissive fake.
- Kept the M3U import playlist-name field in place after previewing tracks by moving the import preview below the editable name field.
- Restored CI on Node 24 by pinning the workflow to the runtime Node major and using the Node 24-compatible `better-sqlite3` 12.x native addon.

## v0.1.95 (2026-08-19)

- Added M3U/M3U8 playlist import: local playlist files are matched against the master track cache by normalized file path first, then by `#EXTINF` `Artist - Title` metadata, with a preview of matched, unmatched, and duplicate entries before import.
- Treated `m3u-file` as a first-class import source across conversion, imported-playlist settings, global playlists, and deletion, with sync fixed to disabled since there is no remote playlist to poll.
- Preserved imported playlist ordering by storing a `source_position` for each playlist track and reading tracks back in that order.
- Moved the Docker runtime to `node:24-alpine` with `better-sqlite3` 12.11.1.
- Fixed CI failing on every push: `lts/*` now resolves to Node 24, where `better-sqlite3` 11.x aborts at process teardown and failed five test files despite every assertion passing.

## v0.1.94 (2026-08-19)

- Verified Plex generated-playlist writes after sync so stale Plex rating keys can no longer be reported as successfully landed when Plex silently drops them.
- Stored confirmed playlist counts and missing-track counts after Plex sync, with warning logs when requested tracks do not appear in the final playlist.
- Pruned stale master-track cache rows for refreshed libraries after successful master refreshes, keeping dead Plex keys out of future smart playlist builds.
- Fixed artist-country selections being preserved when moving through the smart playlist wizard.
- Fixed Lidarr artist-add payloads so `existing`, `latest`, and `first` monitoring modes no longer get sent to Lidarr's narrower `monitorNewItems` field, while preserving valid `all` and `new` modes.
- Added regression coverage for Plex partial playlist writes, stale master-track pruning, and Lidarr monitoring payloads.

## v0.1.93 (2026-08-01)

- Cleared the remaining production `npm audit` findings by refreshing the Express 4 dependency stack in the lockfile, including patched `express`, `body-parser`, `path-to-regexp`, and `qs` versions.
- Kept the update scoped to dependency metadata only; no application behavior or configuration changes are included.
- Verified the release with a clean production audit and the full Node test suite.

## v0.1.92 (2026-08-01)

- Improved Smart Playlist folder picking with live search across the full Include/Exclude folder tree in both the wizard and Settings global-playlist builder. Matches are ranked with prefix hits first and show parent paths for same-named folders.
- Added Plex artist country metadata as a Smart Playlist content filter. After a Master Track Cache Refresh, Plex artist countries such as Netherlands, United Kingdom, France, and Canada can be included or excluded like other tri-state playlist chips.
- Added a **Prefer studio recordings over live/demo/acoustic/remix variants** cleanup option for smart playlists. When a regular studio copy exists with the same recording ID or normalized artist/title, likely non-studio variants are dropped; live-only or demo-only tracks are still kept.
- Preserved smart playlist cleanup settings consistently across global playlist edits and imported playlist conversion state.

## v0.1.91 (2026-07-16)

- Fixed the smart playlist wizard Step 4 folder browser (and the global-playlist folder browser in Settings) only listing folders from the first 2000 tracks: in large one-folder-per-artist libraries the list stopped partway through the alphabet, hiding every later artist. Folder segments are now derived from distinct directories in SQL, so the full folder tree is listed regardless of track count.
- Fixed the **Lidarr: Retry Failed Requests** job permanently wedging when duplicate failed rows accumulated for the same artist/album (e.g. during a long Lidarr outage): re-queueing a second duplicate threw a `UNIQUE constraint` error that aborted the whole job. The retry job is now dedup-aware and constraint-safe — it collapses duplicate failed rows, re-queues one per artist/album under the retry limit, and isolates each item so one failure can no longer stall the job.
- Fixed duplicate failed Lidarr rows accumulating in the first place: enqueuing a request now revives an existing failed row for the same artist/album instead of inserting another.
- Added regression coverage for large per-artist folder browsing and for the duplicate-failed Lidarr retry state.

## v0.1.90 (2026-07-05)

- Fixed scheduled playlist rebuilds for installs where the real Plex owner/admin shares an id with the local setup-admin account: Smart Playlist Sync and Rotating Playlist Sync now keep that media-server owner in scheduler discovery when a per-user Plex token exists.
- Kept setup-only local accounts excluded from playlist scheduler work, preserving the guard that prevents the recovery/admin account from creating personal music state.
- Added regression coverage for setup-admin/media-server id collisions in scheduled playlist discovery.

## v0.1.89 (2026-06-28)

- Fixed scheduled playlist rebuilds for installs where playlist owners were only present in stored playlist rows: scheduler user discovery now includes personal playlist owners and generated playlist owners, not just users with play history or completed preference rows.
- Fixed Smart Playlist Sync so daily and weekly personal playlists use their saved schedule, skip explicitly disabled generated copies, and report per-playlist sync failures instead of marking the whole job as successful.
- Fixed Rotating Playlist Sync so built-in Daily Mix and Curatorr playlist failures are surfaced in the job status instead of being hidden behind a successful job completion.
- Added regression coverage for playlist-only scheduler user discovery.

## v0.1.88 (2026-06-20)

- Fixed scheduled jobs being starved on restart-prone deployments: jobs whose interval elapsed while the container was down/restarting (e.g. the daily Rotating Playlist Sync, Tautulli Gap-Fill, Last.fm Tag Sync) now run on a staggered catch-up shortly after startup instead of waiting a full interval from boot.
- Fixed the app becoming unresponsive during a Smart Playlist Sync: the job now yields to the event loop between playlist builds, so the UI and container healthchecks keep responding while a rebuild runs.
- Added the playlist **created** date to the playlist detail panel, shown alongside the last-updated date.
- Added a **Prefer artist-folder copies over compilations** smart playlist filter that drops the compilation/various-artists copy of a recording whenever the same track also exists in an artist folder — applied even when the deduplicate options are off.
- User-initiated playlist rebuilds now surface failures as an error instead of silently failing, with added logging for Plex add-items HTTP errors.

## v0.1.87 (2026-06-05)

- Added a new **New Music Mix** smart playlist starting point that builds from recent media-server library additions, defaults to one track per album, and sorts by newest additions.
- Added smart playlist filters for added-to-library windows, release year ranges, release date ranges, and release windows so Curatorr can distinguish recently added music from genuinely recent releases.
- Added `library_added_at` support to the master track cache, populated from Plex `addedAt` and Jellyfin/Emby `DateCreated` metadata during Master Track Cache Refresh.
- Added newest-library-addition and newest-release sort modes across smart playlist previews and rebuilds.
- Added regression coverage for album metadata import, library-added timestamps, and release-aware playlist preview filtering.

## v0.1.86 (2026-06-05)

- Fixed smart playlist wizard Step 5 so the summary name now updates live as you type instead of requiring a back/forward step to refresh.
- Fixed custom artwork state in the smart playlist wizard — Step 5 now shows a thumbnail of the current stored image (edit mode) or the pending upload (after back-navigation), making it clear the artwork will be applied on save.
- Improved Spotify integration docs with explicit Spotify Premium requirements for private/owned playlist imports and Developer App ownership restrictions.
- Added a "Source" link in the imported playlist edit modal so Spotify and YouTube imported playlists now show a direct link back to the original source.
- Moved `starfield-3d.js` to the shared `<head>` partial so the background effect loads consistently on all pages.
- Refactored per-page panel and header styles to use scoped `dash-content--<page>` CSS classes across Artists, Blend, Playlists, Tracks, History, Discover, Admin Users, and Settings pages, removing the dependency on body-level page classes.
- History table column header is no longer sticky — it now scrolls with the table content.
- Improved Listening Report profile hero layout with better sizing, padding, and mobile responsive behaviour at narrow viewports.
- Added error logging for playlist rebuild failures and Plex add-items HTTP errors to aid diagnostics.

## v0.1.85 (2026-06-03)

- Fixed Lidarr automation so albums that can never be obtained (no indexer release, or a grab that never imports) are now marked unobtainable and skipped during catalog expansion instead of triggering a daily re-search indefinitely.
- Fixed playlist sync failures caused by a stale Plex machineId — Curatorr now re-fetches the identifier on HTTP 400 and retries automatically, saving the refreshed value for future syncs.
- Tightened the setup-admin music cleanup so the startup data purge is now opt-in rather than always running, preventing accidental data loss when a media-server user ID matches the setup-admin identity.
- Improved getMasterTracks performance with an in-process WeakMap cache that avoids repeated full table scans during smart playlist builds.

## v0.1.84 (2026-05-16)

- Fixed Spotify OAuth callback handling so a successful Spotify authorization can still complete when the browser loses the Curatorr session during the redirect round trip.
- Improved large-library handling by streaming Plex, Jellyfin, and Emby master track refreshes into the database in batches instead of holding the full library in memory at once.
- Reduced expensive full-library reads on Settings and Playlists by moving playlist feature coverage checks into SQL and capping path segment discovery for very large libraries.

## v0.1.83 (2026-04-30)

- Fixed Plex playlist artwork reapplication so Curatorr now uploads stored playlist images directly to Plex instead of relying on Plex to fetch a Curatorr-hosted artwork URL later.
- This hardens imported and generated playlist behavior when Curatorr is temporarily offline, including the reported case where Plex could repeatedly destabilize when opening Spotify-imported playlists after a reboot.
- Added regression coverage for both the new direct artwork upload path and the compatibility fallback to the older URL-based Plex artwork update flow.

## v0.1.82 (2026-04-30)

- Fixed the setup/local admin account model so the recovery account can no longer enter the personal music wizard, build personal playlists, or participate in Lidarr automation as if it were a real listener profile.
- Added startup cleanup for stale setup-admin music data, automatically purging old listening stats, discovery rows, preferences, and other user-scoped records that had already been written to the fallback admin identity in existing installs.
- Tightened scheduler and page scoping behavior so background sync jobs, recommendation rebuilds, and personal overview/discovery state now consistently ignore the setup admin unless an administrator is explicitly previewing another user.

## v0.1.81 (2026-04-19)

- Overview and Report now replace Dashboard as the primary analytics destinations, with dedicated sidebar entries, Overview as the default landing page, the admin "Viewing" strip on both pages, and the old dashboard hidden from normal navigation.
- Refined the analytics UI substantially: Overview now adds period pickers, clickable artist/album/track cards, top playlists, and cleaner heatmap treatment, while Listening Report adds a featured top-track hero, a 52-week activity heatmap, improved chart layouts, and more consistent time-zone-aware date handling.
- Improved workflow reliability across the app: Plex Home user selection now keeps pending state server-side with better avatar handling and protected-user PIN routing, smart playlists gain last-played filters, Lidarr automation can choose default quality/metadata profiles plus monitoring mode for new artists, and Spotify owned-playlist imports handle larger paginated playlists more reliably while URL imports explicitly stay on the public-source path.

## v0.1.80 (2026-04-18)

- Added a new Listening Report experience with period-led analytics, weekly activity comparison, top artists/albums/tracks, tag and decade charts, listening clock, tier breakdown, and quick facts, while moving slower-burn stats to the Overview page.
- Added album-level metadata support across the master track cache and smart-playlist pipeline, so album genres, album styles, and album moods can be filtered independently from track-level genres and moods.
- Reworked smart-playlist content filters and imported-playlist prefills to separate media-server metadata, Curatorr-derived values, and Last.fm tags more clearly, and fixed a report rendering bug that could trigger a `/report` error.

## v0.1.79 (2026-04-18)

- Imported playlists are now much easier to manage from the Playlists page: you can rename them, change their auto-refresh period, and admins can promote supported imported playlists into global shared playlists.
- Plex playlist artwork is now first-class for smart playlists, with auto-generated, preserve-existing, and custom-upload modes that Curatorr can keep in sync after rebuilds.
- The Overview profile now shows a live Now Playing module sourced from active media-server sessions, including paused playback state and current album artwork when available.

## v0.1.78 (2026-04-15)

- Fixed Lidarr artist progression so entries that have genuinely reached `downloaded` no longer return early before the catalog expansion and completion checks run.
- Artists can now advance from intermediate acquisition states through to `catalog_complete` after Lidarr import finishes, instead of getting stuck indefinitely after recovery succeeds.
- Media-server-only downloaded states still short-circuit as before, so Curatorr avoids expanding catalog state before Lidarr has actually imported the files.

## v0.1.77 (2026-04-15)

- Broadened artist collaboration filtering again so recommendation cleanup now catches `duet` labels, credits joined with the word `and`, and more multi-word joint-artist patterns that should not surface as standalone discovery candidates.
- Fixed URL playlist imports on the Playlists page to call the real import endpoints instead of the preview routes, restoring one-click imports for Spotify, YouTube, Last.fm, and ListenBrainz links.
- Collaboration filtering now treats known joint names and multi-word credited artists more aggressively, reducing leftover recommendation noise from soundtrack, duet, and guest-credit naming variations.

## v0.1.76 (2026-04-14)

- Recommendation rebuilds now purge old `suggested` collaboration-credit rows that were written before the collaboration filter existed, so stale joint-credit artists do not linger in Discover after upgrading.
- Collaboration cleanup now runs against the retained suggestion pool during rebuilds, ensuring the newer artist-collaboration rules apply to previously persisted entries as well as newly generated suggestions.
- This removes leftover recommendation noise without requiring users to wait for retention expiry or manually clear stale collaboration suggestions.

## v0.1.75 (2026-04-14)

- Simplified artist collaboration filtering so joint credits are now suppressed whenever any credited artist is already present in the user’s library, reducing recommendation noise for common guest-collaboration patterns.
- Expanded collaboration detection to handle comma-separated credits and ampersand-separated credits with one shared path, improving coverage for suggestions like `Artist A, Guest B & Guest C`.
- Kept the named-band safety guard by only applying the combined-name fallback when at least one credited part looks like a multi-word artist name and none of the parts begin with an article like `The`.

## v0.1.74 (2026-04-14)

- Refined artist discovery collaboration filtering so joint credits already present in the library are suppressed more reliably, including comma-separated primary-artist-plus-guests patterns and person-name collaborations stored under a combined artist name.
- Improved the heuristic to avoid false positives for real band names while still catching temporary collaboration credits, so acts like `Earth, Wind & Fire` and `Southside Johnny & The Asbury Jukes` are less likely to be misclassified.
- The tighter collaboration-credit handling now applies consistently across both library-derived and Last.fm-derived artist suggestions, reducing noisy standalone recommendation candidates.

## v0.1.73 (2026-04-14)

- Discover now reconciles suggested artists against the live Lidarr artist list before review runs, so artists you already added manually in Lidarr are marked as `already_in_lidarr` instead of continuing to appear as fresh Curatorr suggestions.
- Fixed artist progression regressions when Lidarr album references go stale: if an artist was already marked `album_acquired` and Lidarr still reports downloaded files, Curatorr preserves the acquired state and reschedules review instead of dropping the artist back into expansion.
- Filtered collaboration credits out of artist discovery candidates, preventing MusicBrainz-style `feat.`, `featuring`, `ft.`, and known `Artist A & Artist B` joint credits from surfacing as standalone suggestions.

## v0.1.72 (2026-04-14)

- Rebuilt the Artist Pipeline scoring model so Last.fm similar artists compete fairly alongside library-affinity artists: genre affinity now expands compound catalog genres (e.g. Pop/Rock → pop + rock) so Last.fm tags match correctly, and similar artists inherit genre context from their seed artists' catalog genres plus their own Last.fm top tags.
- Fixed a perpetual stale-rebuild loop caused by the model version check comparing against an outdated constant; the pipeline now only rebuilds when the stored model version genuinely differs from the current one.
- Pipeline now refreshes scores for all artists in the full scored pool on each rebuild — not just the top-N — so stale suggested entries outside the display slot get updated scores without waiting for them to rank up first.
- Added "Browse albums" and "Curatorr pick" actions to the pipeline menu: Browse albums loads the artist directly into the Manual Discovery section with a pre-populated artist card; Curatorr pick selects the highest-ranked starter album and sends it to Lidarr automatically.
- Added configurable pipeline discovery settings: sensitivity slider (1–5) controls the minimum Last.fm similarity score required to surface an artist, and a minimum-role gate restricts the Last.fm pool to specific user roles.
- Added a scheduled Artist Pipeline Rebuild job (default every 6 hours) so suggestions stay current without requiring a page visit.
- Fixed inflated legacy scores: 152 rows with pre-model-versioning scores (200–330 range) were reset; actioned artists (in_progress, added_to_lidarr) now show a dash instead of a stale historical score.
- Spotify playlist URL import now works without an active Spotify account connection, falling back to the public-page scraper so users can import shared playlists without OAuth.

## v0.1.71 (2026-04-13)

- Reworked the Discover page around clearer acquisition flows: the top section now separates recent album activity from artist pipeline status, manual discovery aligns more cleanly with the media-card layout, and the artist pipeline menu behaves correctly for top-row entries.
- Added new recent album carousels and richer album popups, including Recently Added and Recently Requested sections, consistent album-card actions, better state-aware popup messaging, fallback artwork handling, and full track details when Lidarr album data is available.
- Fixed Lidarr request cleanup so failed or stale completed requests can be removed cleanly and no longer leave artists permanently stuck in queued pipeline states.

## v0.1.70 (2026-04-13)

- Added broader import and refresh workflows for external playlists: the Playlists page can now import YouTube playlist URLs, Last.fm generated playlists, and ListenBrainz generated playlists, while imported playlists now support configurable automatic refresh periods.
- Reworked the Playlists and User Profile flow so Spotify, Last.fm, and ListenBrainz playlist imports live in one place, imported playlists behave more like first-class editable Curatorr playlists, and profile pages keep only the account-level settings that still matter.
- Clarified discovery and overview behavior across the app with a cleaner Discover artist/request split, non-working queue drag controls removed, stronger overview popup rendering and fallback handling, and more reliable dashboard activity popups for admin sessions and non-library artist rows.

## v0.1.69 (2026-04-12)

- Fixed the animated Music Notes background so disabling it now stops the render loop entirely, tab visibility pauses the effect correctly, and Curatorr no longer burns CPU repainting hidden or disabled canvas frames across the app.
- Fixed stale Lidarr artist and album references so deleted upstream items no longer leave Discover/Lidarr progression stuck until `curatorr.db` is wiped; Curatorr now clears broken links, repairs stored state, and keeps review jobs moving.
- Improved track and playlist workflows: track overview popups now show richer metadata/audio details with pin or unpin actions, Spotify owned-playlist imports work again for larger playlists, and the Spotify import picker is simplified back to owned playlists only.

## v0.1.68 (2026-04-09)

- Added an optional guarded Tautulli repair mode for the daily gap-fill job, allowing Tautulli to upgrade obviously-short Plex listens only when it has a close timestamp match and a longer credible completed play.
- Fixed Plex webhook replay handling so quickly restarting the same track from the beginning no longer traps the earlier partial session as a skip when the combined rolled-up play should count as a proper listen.
- Fixed Lidarr artist progression so Curatorr stops expanding an artist once the tracked album is already present in the local library, including media-server matched cases.
- Fixed analyzer Docker publishing so changes to `scripts/analyze-track-features.py` now trigger a fresh `curatorr-analyzer` image release instead of reusing a stale sidecar image.

## v0.1.67 (2026-04-08)

- Fixed the Admin Users page so playlist totals no longer double-count synced personal playlists, now aggregate across user identity aliases, and show clearer system/user/linked breakdowns with draft counts separated out.
- Fixed Admin Users Lidarr stats so they come from recorded Curatorr usage instead of placeholder progress rows, preventing false `1 / 1 / —` totals for users who had not actually added new content through Curatorr.
- Fixed Lidarr album usage tracking so future album adds reliably record track totals even when the first Lidarr album payload omits `trackCount`, allowing the Admin Users Lidarr tracks column to populate over time.

## v0.1.66 (2026-04-08)

- Added stronger Lidarr monitoring verification and repair for Discover requests, so Manual Discovery no longer treats unmonitored Lidarr album metadata as already added and completed queue rows can re-monitor albums that lost monitoring.
- Added Force Search actions to Discover queue rows and monitored album cards, including a no-reload queue action so manual search state, scroll position, and focus are preserved while Lidarr searches are triggered.
- Added deeper smart-playlist dedupe controls and inspection tools: optional duration/variant/live-album guards now sit alongside the existing dedupe toggles, and the wizard can copy or download a CSV of skipped duplicate matches.
- Fixed release and Discover UI rough edges, including release-popup scrolling on long release notes and ISO album card dates showing only the date instead of the raw `T00:00:00Z` timestamp.

## v0.1.65 (2026-04-07)

- Added a Random Library Mix starting point for smart playlists, with random ordering plus per-artist, per-album, and total track limits so users can build daily library samplers without repeat-heavy results.
- Added Curatorr-generated Decades filters based on each track's year/release-date metadata, including 2020s, while keeping Last.fm tags separate so decade-looking Last.fm tags do not accidentally act like track-year filters.
- Fixed scheduled jobs and stats edge cases: jobs no longer all fire during container startup, the server wizard starts the scheduler and records the first master refresh through job status, Last.fm zero-duration scrobbles replay as plays during rebuilds, and the weekly Last.fm tag sync interval can be saved from Settings.

## v0.1.64 (2026-04-04)

- Discover now uses album-level Lidarr/library reconciliation instead of artist-only presence, including variant matching for standard vs deluxe editions and a Lidarr downloaded fallback when the local media cache has not caught up yet.
- Discover request management is now split cleanly between a live Queue and Added For You history, with row action menus for retry/delete/manual availability overrides and safer failed-request handling.
- Polished the Discover UI with scrollable request popups, a tighter centered action column, smarter queue menu positioning inside the scroller, and drag handles hidden when reordering is not actually available.

## v0.1.63 (2026-04-04)

- Imported Plex and Spotify playlists can now be converted into editable smart playlists, with inferred audio/profile defaults, recommended chip suggestions, a toggle to switch to all detected genres/moods/tags, and an option to keep or remove the original imported mirror.
- Smart-playlist saving is safer: personal and global saves now validate zero-match rule sets, personal playlists can be saved as Curatorr drafts when they currently match nothing, and those drafts now surface directly on the Playlists page for later editing.
- Refined playlist, blend, and dashboard UI behavior with tighter page spacing, clearer Step 2 chip controls in the smart-playlist wizard, better stat-card sizing/consistency, and cleaner blend/dashboard panel spacing.

## v0.1.62 (2026-04-04)

- Reworked Curatorr overview popups to use a Launcharr-style layout with better desktop/mobile sizing, square album artwork, fixed artist backdrops, internal text scrolling, cleaner release dates, and corrected multi-disc numbering.
- Fixed Discover request rows so artists and albums open the correct overview popups, album artwork now resolves from stored Lidarr/manual album data instead of falling back to the artist image, and failed requests get a proper retry button.
- Polished page spacing and scrolling across the app: removed the extra sidebar divider, tightened dashboard/discover/playlist panel gaps, kept the History header visible while scrolling, and refined playlist carousel collapse/expand behavior and page spacing.

## v0.1.61 (2026-04-03)

- Added playlist import workflows for both Plex and Spotify, including Spotify account connection, owned-playlist filtering, previewing matched tracks, and one-click import into Curatorr-managed custom playlists.
- Added imported-playlist review tools directly on the Playlists page: imported cards now show missing counts, imported playlists sort/filter separately, missing source tracks stay attached to the imported playlist, and selected missing rows can be queued for Lidarr review or added straight to the Lidarr queue.
- Improved the playlists page UX for larger imported lists by merging missing rows into the main table, adding imported-playlist refresh support, and auto-collapsing the playlist carousel while you browse the track list.

## v0.1.60 (2026-04-03)

- Added first-class smart-playlist popularity controls powered by Plex `ratingCount`, including album-level Top 3 filtering and absolute popularity slicing (Top 50/25/10/5 percent or custom percentile) directly in the wizard.
- Added popularity flame badges across playlist, tracks, dashboard, history, and blend views so high-performing album tracks are visible at a glance.
- Fixed the smart-playlist wizard flow around advanced rules and general usability: raw `Plex rating count` was removed from the admin-only cleanup step, dropdown headings/layout were corrected, and the modal now keeps a stable height between steps instead of resizing page by page.

## v0.1.59 (2026-04-03)

- Fixed the worst cold-start lag on NAS installs. Curatorr now opens the SQLite database after a sequential pre-read, starts listening before heavy background jobs begin, checkpoints the WAL more aggressively, and truncates it on shutdown. This avoids the long "app is up but unusable" period that happened when startup immediately kicked off expensive playlist/master-track work.
- Fixed smart-playlist template reuse so saved templates now behave like real branching starting points: they preserve advanced filters and the original starting point, can be selected from the first wizard step, and can be updated or deleted later instead of being save-only.
- Improved container startup behaviour by avoiding recursive ownership rewrites across the entire data/config tree and by shipping explicit analyzer CPU/memory caps in the sample compose file, reducing avoidable startup and runtime pressure on lower-spec NAS hardware.

## v0.1.58 (2026-04-02)

- Added analyzer throttling controls — chunk size, delay between chunks (ms), and delay between tracks (ms) are now configurable in Settings under Analyzer Throttling. Useful for low-spec or shared NAS hardware where the analyzer can monopolise CPU or memory.
- Added `--track-delay-ms` flag to the built-in analyzer script; the analyzer sidecar now forwards the configured per-track delay to the script.
- The built-in analyzer now calls `os.nice(10)` at startup to lower its CPU scheduling priority, reducing impact on other processes.
- Added commented-out `cpus` and `mem_limit` resource limit examples to `docker-compose.yml` for users who want hard caps on analyzer resource usage.

## v0.1.57 (2026-03-31)

- Fixed admin users table showing 0 plays and "No play history yet" for users whose Tautulli-stored identity differed from their Plex API username — the table now queries stats using the exact identifier stored in the database rather than deriving it from the Plex API response.
- Fixed admin users table Lidarr stats showing incorrect counts for users who have never used Lidarr automation — caused by the same identity mismatch above.
- Added Lidarr track count tracking — albums added via Lidarr now record the track count so the admin users table can display total tracks added (previously always shown as "—").
- Added retry button on failed "Added for you" items in the Discover page — clicking the inline icon re-queues the request and immediately triggers processing.

## v0.1.56 (2026-03-31)

- Fixed the root cause of slow startup and general app sluggishness on NAS hardware: every log entry was synchronously writing and renaming a 239 KB file to disk, blocking the Node.js event loop. Log writes are now debounced to at most one disk write per second.
- Added a server-side in-memory cache for the Plex/Jellyfin/Emby art proxy routes (`/api/plex/art`, `/api/ms/art`), eliminating redundant upstream image fetches on the playlist page and across the app.
- Fixed two unconditional full-table-scan UPDATE statements in the startup migration that ran on every container restart even when no rows needed updating.
- Added an 8-second timeout to the Docker Hub version check so a slow or unreachable connection does not hang the `/api/version` response.

## v0.1.55 (2026-03-31)

- Fixed track analysis crashing entire chunks when DSF/DFF (DSD) files are encountered — the analyzer now skips these unsupported formats rather than attempting ffmpeg conversion that can exhaust memory on low-spec NAS hardware.

## v0.1.54 (2026-03-31)

- Hardened database migration to re-verify column existence before creating partial indexes, preventing `SqliteError: no such column` crashes when upgrading from older installs.
- Fixed Electron desktop wrapper so fatal curatorr startup errors show a dialog instead of silently killing the process.

## v0.1.53 (2026-03-31)

- Fixed Windows desktop startup crash where upgrading from an older install caused a fatal `SqliteError: no such column` due to partial indexes being created before the columns they reference were migrated.
- Fixed dashboard stat counts (excluded tracks, skip-tier artists, belter tracks, heard tracks) showing incorrect values by using the correct user ID in queries.

## v0.1.52 (2026-03-30)

- Clarified regex-based playlist filtering so the UI now labels those rules as exclusions, reducing confusion around `does not match regex` behavior.
- Added full file-path matching support for regex exclusion rules so mixed compilation folders can be filtered without selecting each folder manually.
- Fixed global playlist filter editing so existing file-path rules load and round-trip correctly in Settings.

## v0.1.51 (2026-03-30)

- Reverted Docker runtime base from Debian slim back to `node:20-alpine`; `wget` is now explicitly included so compose healthchecks work without changes.
- Fixed CI hang: `server.close()` now calls `closeAllConnections()` first so keep-alive connections don't block test teardown.
- Fixed CI hang: media server session polling timer in the webhook handler now calls `.unref()` so the Node.js process exits after tests complete instead of waiting for the next poll interval.

## v0.1.50 (2026-03-30)

- Fixed the main Curatorr Docker image healthcheck regression by restoring `wget` in the runtime image after the move from Alpine to Debian slim.
- Fixed repeated restarts on installs that use the existing compose healthcheck `wget -q -O /dev/null http://127.0.0.1:7676/`, including the default `/share/Docker` deployment.

## v0.1.49 (2026-03-30)

- Fixed analyzer tag reuse in Docker publishes so release tags now fall back to the nearest existing analyzer image on Docker Hub instead of assuming the immediately previous git tag was published successfully.
- Restored complete aligned release tagging for `curatorr` and `curatorr-analyzer` after the `v0.1.48` analyzer retag step failed looking for a non-existent `v0.1.47` analyzer image.

## v0.1.48 (2026-03-30)

- Fixed Docker release packaging for the main Curatorr image by moving the app container off Alpine/QEMU for native module installation and using a Debian-based Node image instead.
- Fixed runtime user switching in the container entrypoint so the same image continues to support `PUID` and `PGID` overrides after the base-image change.
- Restored a clean path for tagged multi-arch publishes after the `v0.1.47` app image failed during the ARM64 build stage.

## v0.1.47 (2026-03-30)

- Added richer playlist management controls with per-card audience badges, Launcharr-style playlist filtering, status-aware ordering, and enable/disable actions for personal, external, blend, global, and system playlists.
- Added broader smart-playlist deduplication and ordering controls, including release-variant title dedupe plus shared base/final ordering support across personal, external, and system playlists.
- Fixed disabled and external playlists so they can be deleted cleanly, external toggles now stay in sync with user-profile source settings, and filtered playlist carousels no longer leave a shifted gap after narrowing the visible set.
- Improved analyzer-side release readiness with clearer unreadable-track error handling and release workflow support for optional shared announcements plus analyzer image reuse when the sidecar has not changed.

## v0.1.46 (2026-03-29)

- Replaced the old smart-playlist editors with the new multi-step wizard for create and edit flows, including personal, blend, and global playlists from the same UI.
- Added settings-derived starting points for `Curatorr`, `Crescive`, and `Curative`, plus a new `Wake Up` audio profile and broader audio/content preset seeding.
- Added smarter wizard previewing and filter controls, including eligible-pool vs final-playlist counts, tri-state tier filters, per-section `Any/All` include matching, accordion sections, and admin-only advanced folder/regex settings.
- Fixed analyzer batch processing so unreadable or broken tracks are skipped instead of aborting the whole chunk, and surfaced richer analyzer failure details in the app.

## v0.1.45 (2026-03-29)

- Fixed the npm lockfile so GitHub Actions `checks` can run `npm ci` successfully against the committed dependency manifest.
- Keeps the analyzer release packaging and multi-arch Docker publish fixes from `v0.1.44`, including tracked analyzer worker scripts and `linux/amd64` plus `linux/arm64` analyzer images.

## v0.1.44 (2026-03-29)

- Fixed release packaging so the analyzer worker scripts are tracked in Git and included in tagged source checkouts used by GitHub Actions.
- Fixed analyzer Docker builds failing with missing `scripts/analyze-track-features.py` and `scripts/analyzer-sidecar.py` during `COPY`.
- Keeps the `v0.1.43` Docker publish fix so `mickygx/curatorr-analyzer` continues to publish for both `linux/amd64` and `linux/arm64`.

## v0.1.43 (2026-03-29)

- Fixed Docker Hub publishing so `mickygx/curatorr-analyzer` is now released alongside the main app image instead of being skipped by the publish workflow.
- Fixed analyzer sidecar image publishing to target both `linux/amd64` and `linux/arm64`, restoring sidecar support on x86_64 Docker hosts.
- Split GitHub Actions build-cache scopes for the app and analyzer images so the two multi-arch builds do not overwrite each other's cached layers.

## v0.1.42 (2026-03-29)

- Added analysis-based smart-playlist sort modes including BPM, energy, danceability, Camelot wheel, and DJ-flow ordering for global, personal, and blended playlist builders.
- Fixed the smart-playlist builders and preset cards so they render cleanly in both light and dark themes, with improved modal sizing, readable helper text, and better field spacing.
- Fixed local-admin dashboard banners and builder notices in light theme so Plex sign-in guidance, preview labels, and other theme-sensitive text stay readable.
- Fixed duplicate personal playlist records pointing at the same Plex playlist by deduplicating stale rows and preventing duplicate-name saves for the same user.
- Fixed analyzer-sidecar workflows in production so the sidecar must see the exact media path Curatorr exports, preventing zero-row analysis runs caused by mismatched mounts.

## v0.1.41 (2026-03-28)

- Added an optional analyzer sidecar and custom analysis pipeline workflow for automatic BPM, musical key, Camelot key, energy, and danceability enrichment, with chunked processing, progress updates, and Docker-friendly defaults.
- Added track enrichment workflows around MusicBrainz release dates, feature manifest import/export, and Plex loudness sync so Curatorr can combine external metadata, local analysis, and Plex loudness data in one shared enrichment store.
- Added feature-driven playlist presets for both global and personal playlists, including visual preset cards, Camelot focus/spread controls, coverage-aware preset gating, and live feature-match counts while editing.
- Extended Camelot matching to support multiple focus keys plus exact, adjacent, relative major/minor, and full harmonic-set modes, with inline help explaining the DJ wheel notation.
- Fixed feature filters and preset previews so tracks without BPM/energy/danceability data are excluded instead of being treated like zero-valued matches, preventing massively inflated preset counts.

## v0.1.40 (2026-03-28)

- Added a new generated rotating playlist type called `Curatorr`, blending familiar favourites with discovery tracks using configurable target size, discovery ratio, artist caps, cooldowns, and track filters.
- Expanded Daily Mix into a fully configurable rotating playlist with controls for favourite, suggested, and fresh-track mix, total track count, per-artist caps, repeat cooldown, and filters.
- Unified Daily Mix and Curatorr rebuild/sync handling so jobs, playlist rebuilds, stored playlist membership, wizard creation, and playlists-page support all behave consistently.
- Fixed settings persistence so very small Daily Mix and Curatorr playlist sizes are saved correctly instead of being clamped back to older minimum values.
- Fixed missing strict-match defaults in user preferences, preventing first-save and ListenBrainz fallback-path issues.

## v0.1.39 (2026-03-28)

- Added max track duration setting in Settings → Smart Playlists — tracks longer than the configured limit (default 10 minutes) are excluded from Crescive, Curative, and personal smart playlists, preventing long live recordings from negatively skewing play-skip scoring.
- Improved cross-source playlist matching so Last.fm and ListenBrainz tracks resolve more reliably against Plex library items even when metadata differs slightly.
- Fixed featured-artist text in track titles and artist names causing otherwise identical songs to miss the library match step.
- Fixed parenthetical and bracketed title suffixes such as remaster, live, and remix labels causing playlist seed tracks to fail matching when Plex stores a cleaner title.

## v0.1.37 (2026-03-28)

- Added ARM64 Docker image — the published image is now multi-arch (`linux/amd64,linux/arm64`), so Raspberry Pi and Apple Silicon NAS devices can pull a native image without emulation.
- Fixed user-created smart playlists (personal playlists) not being rebuilt by the scheduled sync job — they are now included alongside Crescive, Curative, and Daily Mix in every automatic sync cycle.
- Fixed admin preview showing no playlists or play history when a Plex user's webhook identity differs from their OAuth login identity (e.g. numeric Plex account ID vs username) — the system now carries both identities separately and uses the correct one for each type of query.
- Fixed playlist artwork not loading in admin preview — the previewed user's own Plex token is now used when fetching playlist artwork, instead of the admin token which cannot see other users' playlists.
- Fixed duplicate and triplicate tracks appearing in Crescive and Curative playlists when the same song exists across multiple albums — tracks are now deduplicated by normalised artist and title, keeping the highest-rated copy.
- Fixed featured-artist variants (e.g. `Eminem f/ Eye-Kyu`) being treated as different artists from the primary during deduplication, causing both versions of the same song to appear in a playlist.
- Fixed dashboard playlists panel showing empty when viewing another user in admin preview.

## v0.1.34 (2026-03-26)

- Added playlist-style select, view, and add controls to manual discovery album cards and Curatorr picks, with richer album overview modals including track lists and ordered fallback albums.
- Added direct edit actions for global playlists from Settings and the Playlists page, and added independent enable toggles for Crescive and Curative generated playlists.
- Fixed recent play consolidation so repeated listens merge more reliably across pause/resume and metadata variation, and the dashboard recent-plays panel now reflects the rolled history view.
- Fixed Plex webhook re-registration so stale Curatorr `/webhook/plex` URLs are pruned automatically instead of accumulating in Plex.

## v0.1.32 (2026-03-23)

- Restored the Blend page header status area so the current version badge and the light/dark theme toggle appear again.
- Polished the Blend page layout by tightening panel spacing, reducing oversized helper text, and matching the Top Blended Artists and Top Blended Tracks panel heights more closely.
- Restored the leading left-edge gutter on the Playlists and Blend carousels so the first card no longer sits flush against the panel edge.

## v0.1.31 (2026-03-23)

- Fixed the Plex Home login flow again by preventing duplicate profile-selection submits from dropping users back to `/login` after choosing their home profile.
- Fixed Blend and blended smart-playlist user avatars for normal Plex users, so non-admin sessions now resolve live Plex/Home profile images instead of falling back to initials only.
- Simplified the smart-playlist tier filters by removing the redundant `All` option and tightening the tier-chip layout under the Artist Tier and Track Tier labels.

## v0.1.30 (2026-03-23)

- Fixed a Plex Home login loop where some browsers would drop the cookie-backed session before profile selection completed, sending users back to `/login` after successful Plex authentication.
- Fixed the Blend page shell so it now loads the shared dashboard scripts, restoring the animated music-note background and the user-pill pop-up menu.

## v0.1.29 (2026-03-23)

- Added a new Blend page with a compatibility-ranked user carousel, playlist-style artwork cards, and live shared artist/track breakdowns for building blends around the current listener.
- Added blended smart playlists, allowing playlists to be generated from two or more users instead of a single listener.
- Added a Plex owner sign-in token fetch flow to the server setup wizard, so Plex tokens can be stored without manual copy/paste.
- Fixed the user setup wizard so Plex-backed genre and artist selection bootstrap correctly even when the Plex token was skipped earlier in setup.
- Fixed Plex playback finalisation so repeated plays of the same track are tracked as separate completed events instead of collapsing together.
- Fixed Lidarr artist-list request error handling for abort/timeout cases and increased the request timeout for large libraries.

## v0.1.23 (2026-03-19)

- Added Last.fm Neighbours station playlist — toggle alongside Recommended, Mix, and Library in User Profile.
- Added Last.fm Full History Backfill controls to User Profile — users can now trigger and reset their own backfill without admin access.
- Fixed Last.fm History Backfill incorrectly marking history as complete after the first batch when more than 10,000 scrobbles exist; the cursor now advances correctly across all pages.
- Fixed playlist carousel overflowing the page horizontally instead of scrolling internally.
- Added Last.fm Tags, Last.fm Sync, and Last.fm Backfill as separate filter options in the Settings activity log.

## v0.1.22 (2026-03-19)

- Added Plex Home Users support — profile picker shown after Plex SSO when multiple home users exist, with PIN entry for PIN-protected profiles.
- Added setup wizard step 6 prompting the admin to sign in with Plex immediately after server setup completes.
- Added local admin banner on Dashboard, Discover, History, and Playlists directing local admin users to sign in with Plex to access music features.
- Fixed confirm password fields in `/setup` and wizard step 1 using `autocomplete="new-password"`, which triggered Firefox's password generation UI on the confirmation field.
- Fixed Plex Home PIN entry field using webkit-only `-webkit-text-security: disc` with `type="tel"`, causing PIN digits to display as plain text in Firefox. Now uses `type="password"` with `inputmode="numeric"`.

## v0.1.21 (2026-03-19)

- Unified all playlist naming to `Type (Username)` format — Crescive, Curative, Daily Mix, global, and personal playlists are renamed in Plex in-place on first sync after upgrading.
- Added automatic Plex playlist rename on sync whenever the stored title drifts from the desired title.
- Fixed Last.fm station playlists: resolveMachineId was called with userId instead of config (preventing Plex playlist creation), and master track lookup used snake_case keys against a camelCase result set (causing 0 track matches). Both bugs introduced in v0.1.18.

## v0.1.20 (2026-03-19)

- Fixed Last.fm station playlist track matching: internal lookup used snake_case column names against a camelCase result set, causing 0 tracks to match regardless of library content.
- Fixed Last.fm station playlists incorrectly adopting the Curative Playlist's Plex ID due to a legacy title fallback being applied to all playlist types. Each station now gets its own independent Plex playlist.

## v0.1.19 (2026-03-19)

- Fixed Last.fm Station Playlists (Recommended, Mix, Library) silently failing to sync to Plex due to an incorrect argument passed when resolving the Plex server identifier. Playlists now create and update correctly on every Smart Playlist Sync run.

## v0.1.18 (2026-03-19)

- Added per-user Last.fm History Sync: set a Last.fm username in User Profile to pull scrobble history into Curatorr on a configurable schedule, feeding artist and track scoring the same as Plex/Tautulli plays.
- Added Last.fm History Backfill: a manually triggered job that pages backwards through a user's full Last.fm history in batches, with a resumable cursor so it can work through years of history across multiple runs.
- Added Last.fm Station Playlists: Recommended, Mix, and Library stations can be enabled per user in User Profile and are kept in sync as Plex playlists (`Recommended (Last.fm)` etc.) on every playlist sync cycle.
- Fixed duplicate playlist creation: Curatorr now searches Plex by title before creating a playlist, preventing duplicates when the database is reset or migrated.
- Renamed Crescive and Curative playlists to `Crescive Playlist (username)` / `Curative Playlist (username)` so the playlist type is visible in Plexamp's truncated playlist list. Existing playlists are renamed in place on first sync.

## v0.1.14 (2026-03-16)

- Refined the day-theme styling across filter controls, panel chrome, discover titles, and Plex modals so the light theme now uses a consistent readable surface treatment instead of falling back to dark-theme colors in key UI areas.

## v0.1.13 (2026-03-16)

- Fixed the server wizard Tautulli skip path so choosing to skip Tautulli setup now renders the next wizard step correctly instead of calling the render helper with the wrong argument shape.

## v0.1.12 (2026-03-16)

- Fixed Crescive and Curative manual rebuilds so they now perform a true full rebuild from current user preferences instead of only evolving the existing playlist state.
- Fixed always-include artists so playlist rebuilds now reapply the configured favorite-artist track percentages correctly across both generated playlists.
- Refreshed the README and wiki with current product screenshots for dashboard, login, discovery, and playlists, and added a generated PNG app icon for docs and release assets.

## v0.1.11 (2026-03-16)

- Fixed Lidarr artist tagging so Curatorr now tags artists even when the artist already exists in Lidarr or the request path reaches an already-monitored item.
- Added a Lidarr tag backfill utility for existing Curatorr-managed artists and made album-tag failures explicit on Lidarr servers that do not expose album tag support.
- Fixed local Curatorr admin scoping so dashboard, artists, tracks, and history stay globally scoped without generating fake per-admin discovery suggestions.
- Fixed Settings so “Last Curatorr login” now surfaces existing Plex-auth login timestamps and records future Plex logins into the same Curatorr login store.
- Improved history-page responsiveness by caching repeated artist and album artwork proxy requests, reducing expensive repeated upstream lookups during table renders.
- Aligned history and artists table headers with their content columns for a cleaner media-table layout.

## v0.1.10 (2026-03-16)

- Added user-created personal smart playlists with inline previewing, build/sync support, and richer playlist management controls.
- Expanded playlist filtering with genres, Plex moods, and stored Last.fm artist tags across settings, playlist creation, and preview flows.
- Improved playback tracking by consolidating split listens within a 10-event lookback so pause/resume or quick restart sequences accumulate into one play instead of creating false skips.
- Added a scheduled Last.fm tag sync job plus mood ingestion in the master track refresh pipeline, so playlist filters have richer metadata to work with.

## v0.1.9 (2026-03-16)

- Reworked playlist management around a card carousel, inline rebuild actions, background full-playlist loading, and sortable track tables that keep the visible slice small while sorting against the full playlist.
- Unified the playlist, tracks, artists, and history tables around the same compact media-table pattern with artwork-aware columns, sortable headers, consistent filtering, and shared panel controls.
- Refreshed the dashboard and discovery surfaces with playlist and active-stream carousels, cleaner recommendation panels, and tighter mobile behavior for discovery ledgers, dashboard widgets, and playlist views.
- Improved discovery artwork loading and caching so recommendation art renders more reliably without blocking the page on repeated upstream lookups.

## v0.1.8 (2026-03-13)

- Fixed Launcharr embed scrolling so long Curatorr pages, including Ages, can scroll to the real bottom of the content instead of being clipped inside a fixed-height iframe shell.
- Updated the embedded layout to use document-level scrolling in Launcharr mode while keeping the standalone Curatorr layout unchanged.

## v0.1.7 (2026-03-13)

- Switched Curatorr to a Plex-first playback model with a selectable live playback source, so Plex webhooks can drive now-playing and play scoring while Tautulli remains available as an optional backup source.
- Reworked Plex play ingestion to accumulate session progress across play, pause, resume, scrobble, and next-track transitions, reducing false skips, duplicate recent-play rows, and bad track-length assumptions.
- Brought Tautulli webhook ingestion onto the same session-accumulator model and limited Tautulli daily sync to gap-fill and repair work instead of overwriting plays already recorded by Plex.
- Added automatic Plex webhook registration during setup and from Settings, including server-side webhook enablement and clearer Plex/Tautulli setup guidance in the UI.
- Expanded Lidarr recommendation handling with clearer recommendation wording, fixed stale queue states, separate automatic-add caps, manual vs automatic source labels, and Curatorr-applied Lidarr tags for artist and album adds.

## v0.1.6 (2026-03-12)

- Hardened inbound webhook handling with a shared-secret protected URL for Plex and Tautulli, and surfaced the secure webhook URL directly in Settings.
- Fixed Tautulli webhook auto-registration so the Settings button now saves the webhook URL, enabled triggers, and JSON payload instead of creating a blank notifier.
- Restricted the Lidarr image proxy to authenticated requests and approved media-cover paths only, preventing unauthenticated use of the stored Lidarr API key.
- Tightened admin-only utility APIs and stopped rendering plaintext Plex, Tautulli, and Lidarr credentials to `co-admin` users in Settings.
- Moved Plex and Tautulli credentialed API calls away from query-string authentication to reduce token leakage in logs and upstream requests.

## v0.1.5 (2026-03-11)

- Fixed Plex settings so the saved Plex token remains in the masked input after save, matching the machine ID field and avoiding the appearance that the token was cleared.
- Fixed the Settings route to expose stored-secret state consistently for Plex, Tautulli, and Lidarr, so saved credentials render correctly in the UI.
- Added Launcharr-style release loading in About settings, so Curatorr now lists recent releases from `docs/release/releases` and shows real changelog highlights in the release modal.

## v0.1.4 (2026-03-11)

- Fixed onboarding redirects so locally created Curatorr accounts, including the setup admin, are no longer forced into the server wizard automatically. Plex accounts still auto-run onboarding when required.

## v0.1.3 (2026-03-11)

- Changed onboarding so the personal wizard only auto-runs for Plex accounts. Locally created Curatorr users, including the setup admin, can still launch it manually when needed.

## v0.1.2 (2026-03-11)

- Fixed the first-run setup flow so the server wizard no longer shows a duplicate second admin account step.
- Fixed personal wizard handoff so both local and Plex logins are redirected into the favourite-genres flow when the user has not completed onboarding.
- Fixed the user wizard to warm the master track cache before rendering, so genre choices appear on fresh installs instead of showing an empty first step.
- Added local ignore rules for temp compose and temp data folders used during release testing.

## v0.1.1 (2026-03-11)

- Added Launcharr-friendly embed mode with iframe-safe chrome removal, theme syncing, and configurable allowed embed origins.
- Added a manual Tautulli webhook registration action in Settings, alongside clearer Tautulli setup guidance.
- Fixed Tautulli webhook registration to fall back to Curatorr local or remote URLs when a dedicated webhook URL is not set.
- Improved release scaffolding for GitHub releases and Docker Hub publishing.

## v0.1.0 (2026-03-11)

- Initial Curatorr release notes scaffold.
