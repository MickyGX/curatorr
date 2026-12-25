# Features to describe in the launch

| Area | Safe public description | Boundary |
| --- | --- | --- |
| Interface | Refreshed Overview, Report, History, Playlists, Library, Discovery and Settings | Classic remains a presentation option, not a rollback mechanism |
| Library | Tracks, artists and albums together, with artwork, filters and detail drawers | Source/account permissions still apply |
| Discovery | Recommendations, missing music, requests and existing search tools together | Direct acquisition is experimental |
| Playlist builder | Illustrated starting points, audience choices, sound profiles and adjustable filters | Existing builder remains available; no claim that a different generation algorithm was introduced |
| Listening Room | Plex browser playback, persistent player, queue actions, artist radio and visualisers | Requires the listener's own Plex sign-in; local admin cannot borrow another account's playback identity |
| Related music | Plex sonic suggestions where available, metadata fallback otherwise | No universal sonic-analysis claim |
| Favourites and ratings | Explicit player actions sync with the signed-in Plex account | These are real external writes, including on a parallel copy |
| Audio options | Optional EQ, lyrics when available, prepared waveforms and bounded gapless/crossfade | Depends on provider analysis, codecs, browser memory and device behaviour |
| Backup/restore | Full installation backup/restore in 0.1.123 and 1.0 | Archive excludes Docker settings/images, music files, browser queues and external symlink targets |
| Other sources | Existing Jellyfin, Emby and Navidrome curation tools remain | Listening Room is informational for these sources; no browser playback claim |

Do not advertise offline downloads, accompanying native apps, non-Plex audio, remote-output parity, automatic preview-data merge-back or fully validated direct slskd acquisition as complete.

Each installation has one music source. A second source requires separate configuration and data. An optional parallel preview must not share writable appdata with stable and is not a read-only sandbox.
