# Explore the Curatorr 1.0 preview

The Curatorr 1.0 preview is available to try, and I've put together a short video showing where it's heading.

- A refreshed interface with listening insights and artwork throughout.
- Library brings tracks, artists and albums together. Discovery brings recommendations, missing music, requests and search into one place.
- An illustrated playlist builder, with the existing builder and Classic interface still available.
- Listening Room adds Plex playback, queues, artist radio, favourites, ratings and visualisers, with playback continuing as you move between pages.

Browser playback currently needs your own Plex sign-in. Jellyfin, Emby and Navidrome retain their source-specific curation tools, with an informational Listening Room preview. Gapless/crossfade depend on browser memory and codec support. Offline downloads and non-Plex browser playback are not included; direct slskd acquisition remains experimental.

Start with the [preview installation, backup and rollback guide](https://github.com/MickyGX/curatorr/wiki/1.0-Preview). The [0.1.123 release](https://github.com/MickyGX/curatorr/releases/tag/v0.1.123) adds in-app backup and restore. Back up before upgrading and retain the previous image with its matching pre-upgrade data.

The reviewed preview image is `mickygx/curatorr:1.0-preview-cf4bcd140260`. You can upgrade a backed-up installation or use a separate copy. Never share writable data between instances. A parallel copy can still affect providers through manual syncing, acquisition or explicit ratings and favourites. Classic changes the interface; it does not undo database changes.

The 1.0 work stays on its dedicated branch while the preview gathers feedback. Stable 0.1 remains available.

If you try it, please [report feedback](https://github.com/MickyGX/curatorr/issues) with the preview version, source, account role, device/browser and steps to reproduce. Screenshots are useful, but please remove private details and don't attach backup archives or tokens.

[Browse the screenshot gallery](https://github.com/MickyGX/curatorr/blob/codex/1.0-ui-refresh/docs/1.0-PREVIEW-SCREENSHOTS.md).
