# Listening Room, first working player

Listening Room is available on the dedicated 1.0 branch. It uses Curatorr's neutral B surfaces, restrained theme accent, compact artwork rows and shared track detail drawer.

Implemented:

- Plex original-file audio through an authenticated same-origin streaming proxy. The signed-in listener's session token stays on the server. Local administrators cannot borrow the owner's connection token.
- Metadata access is checked with that listener's token. Only tracks in the stored library and configured music sections can stream. File paths come from Plex metadata; arbitrary URLs, redirects and multipart range requests are rejected.
- Range requests for seeking, streaming with backpressure, and cancellation on disconnect. Audio is not buffered in full by Curatorr.
- Recent listening, most played, unheard, a shuffled sample, whole-library search, and stored playlists. Results load in pages of 50, up to 500 in one browsing selection. This is a browser queue, independent of server playlist syncing.
- Play/pause, previous/next, shuffle, repeat all/one, volume/mute, keyboard seek and Media Session actions where supported. Queue survives reload in this browser tab; reload never starts playback automatically. A persistent workspace keeps playback alive across normal Curatorr page navigation, with a mini player outside Listening Room.
- Fixed playback controls, wave-style progress with the actual playback position, and three audio-reactive artwork visualisers: Wave, Spectrum and Orbit. Motion stops while paused or hidden and respects reduced-motion preferences.
- Current-track stored listening totals and the same details/preferences drawer used elsewhere. Track, album and playlist drawers can start playback directly in the mini player. Artist drawers start artist radio, blending the selected artist with library artists matched by shared stored artist tags or genres. Radio refills at the end of its queue; it does not fetch or acquire new music.

Current limits, for review:

- Playback currently supports Plex direct play. A browser must support the original file's codec. Transcoding and Jellyfin, Emby and Navidrome playback are not implemented yet.
- Normal in-app navigation keeps audio alive. A full browser refresh, closing the tab, signing out or changing account stops playback.
- Listening Room records actual time heard into this Curatorr instance, excluding paused time and seek jumps. A play keeps one history row across pause/resume and retries. Track and artist counters are credited once when it finishes, is skipped or is stopped. No Plex timelines, provider writes or playlist rebuilds are sent. Listening below one second is ignored.
- The seek line is a designed sine wave, not a precomputed track amplitude waveform. The artwork visualiser does use live audio samples.
- Gapless playback, crossfade, loudness levelling, casting/remote output, lyrics and offline downloads remain future work. No controls claim those features exist.

Tests cover scoped queue data, escaped search, pagination, direct track selection, authentication, owner-token isolation, library permissions, safe part paths, range forwarding and unchanged play history. Browser transport testing uses a clearly separate local-only generated WAV fixture, never committed or installed on NAS. Real Plex verification is recorded in the preview handover.

Persistent playback uses a same-origin workspace with the player and normal server-rendered pages kept in separate frames. Account identity changes and sign-out leave that workspace. Downloads retain their ordinary handling. Listening sessions are durably tracked in the additive browser_player_sessions table; no existing tables are altered. A previous version can ignore this table. Preview update steps take a copy of the preview database before enabling recording.
