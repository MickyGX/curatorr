# Curatorr 1.0 preview: a refreshed interface and a built-in Plex player

I've been working on a bigger update to Curatorr, and the 1.0 preview is available to try.

Library now brings tracks, artists and albums together. Discovery combines recommendations, missing music, requests and search. There are refreshed listening reports and an illustrated playlist builder, with the existing builder still available.

Listening Room is a big part of this update: Plex playback inside Curatorr, a player that stays with you between pages, queues, artist radio, favourites, ratings and visualisers. It needs your own Plex sign-in. Jellyfin, Emby and Navidrome keep their curation tools, but browser playback for those sources isn't included.

The short promo gives an overview. The longer walkthrough shows the actual interface using a local demo copy with a demonstration name/avatar and original music.

If you'd like to try it, start with the [installation and rollback guide](https://github.com/MickyGX/curatorr/wiki/1.0-Preview). Back up first. Stable 0.1.123 includes in-app backup and restore, and the preview has a dedicated Docker image.

You can upgrade a backed-up installation or try a separate copy. Don't share writable data between instances, and remember that manual provider actions on a copied instance can still change playlists or ratings. Classic remains available, but switching the interface isn't a database rollback.

This is a preview. Browser/device behaviour varies, offline downloads aren't included, and direct slskd acquisition is still experimental.

I'd be interested to hear what feels useful, what feels confusing and whether anything gets in the way of your normal workflow. [GitHub issues](https://github.com/MickyGX/curatorr/issues) are the best place for reproducible bugs. Please include the preview version and device/browser, without tokens, backups or private logs.
