# Listening Room (1.0 preview)

Listening Room is the browser music player in the [public 1.0 preview](1.0-Preview.md). It currently requires your own Plex music account. The local administrator manages the server and cannot borrow its owner's Plex identity. Other sources have an informational preview page.

![Listening Room player](../media/1.0-preview/09-listening-room.jpg)

This screenshot uses the real player UI with synthetic audio and cached artwork in an isolated demo.

## Playing and queueing

Choose recent listening, most played, rediscover, unheard, a search result or a stored playlist. Play controls on track, album and playlist artwork start the selection; artist playback starts artist radio using the artist and related library music. Drawer and track-row menus offer **Play next** and **Add to queue**. Queue and Related lets you inspect the queue and find more music; Plex sonic recommendations are used when supplied, with metadata fallback. Radio does not acquire missing music.

Playback continues across normal Curatorr page navigation. Use the full-width bottom player or the small artwork/controls drawer at the right below navigation. The compact drawer retracts on page scrolling and can be expanded manually. Full refresh, sign-out and closing the tab stop playback. A saved queue/position can be restored for the same listener, but refreshing never starts audio automatically. Browser storage is not portable offline music.

Play/pause, previous/next, shuffle, repeat, volume, seek and supported browser Media Session controls share one playback engine. Recorded listening excludes pauses and seek jumps and belongs to this Curatorr instance. It does not rebuild or sync the selected server playlist.

## Ratings and favourites

The star opens a five-star selector; its fill shows the current rating. The heart follows Plex ratings: favouriting sets five stars, and removing the favourite clears the rating. Explicit changes apply to the signed-in Plex account and are shared across supported menus, drawers and the player. These differ from Curatorr's calculated listening tiers and manual pin/exclude preference. A copied preview is not read-only merely because jobs are disabled.

## Visuals and settings

Open **Player settings** from Listening Room, Settings → Player or account settings → Player. The shared drawer groups Playback, Radio, Visuals and Audio details.

- Click artwork for Wave, Spectrum or Orbit visualisation. Artwork atmosphere can put a subdued album background behind the player.
- Paused progress is a straight line. Playing progress can use the sine display or layered frequency-reactive style, clipped to the played portion. Optional measured peaks use audio already decoded for prepared transitions; the decorative sine line is not an analysed waveform.
- Expanded/native full-screen views retain player controls and settings; Escape returns to the ordinary view. Motion respects reduced-motion preferences and hidden pages.
- Optional gapless and 2/4/6/8-second crossfade need fully prepared current/next tracks. Read the ready/fallback status. Large or unsupported files use ordinary playback; same-album/artist unshuffled tracks do not crossfade. Source silence remains.
- Optional Track/Album loudness attenuation uses available Plex analysis. Five-band EQ and provider lyrics are available subject to browser and Plex metadata support. They do not promise exclusive/bit-perfect output or universal lyrics availability.

## Boundaries and troubleshooting

Direct original-file playback is the default; codec support depends on the browser. Experimental conversion is not a guarantee of automatic fallback. Temporary preparation uses bounded memory, not persistent offline downloads. Large queues are paged; browser storage and decoded-audio budgets have separate limits.

Own-Plex access is checked server-side. If audio fails, confirm the intended Plex account, connection and codec; Retry preserves the queue. Keep experimental Plex playback reporting disabled pending full reconciliation testing. Offline downloads, native/remote outputs and other-source browser playback are not included.

For detailed limits see [audio capabilities](https://github.com/MickyGX/curatorr/blob/codex/1.0-ui-refresh/docs/1.0-AUDIO-CAPABILITIES.md), [transition evidence](https://github.com/MickyGX/curatorr/blob/codex/1.0-ui-refresh/docs/1.0-TRANSITION-VALIDATION.md) and [large queues](https://github.com/MickyGX/curatorr/blob/codex/1.0-ui-refresh/docs/1.0-LARGE-QUEUES.md). The owner's Z Fold checks and generated-audio soak passed within their recorded scope; this is not all-device certification.
