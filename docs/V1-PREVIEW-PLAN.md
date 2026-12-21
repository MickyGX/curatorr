# Curatorr 1.0 trial and migration plan

Status: local development on `codex/1.0-ui-refresh`. No release, push, image publication or production deployment is authorised by this document. Package version remains 0.1.122 until an approved release is prepared.

## Two experiences, one installation

The Classic / New UI switch changes a browser preference cookie. Both presentations use the same authenticated session, data, permissions, routes and settings. It does not create another music identity or migrate a database. Existing artist, history, playlist and provider features remain available. The new branch defaults to the new presentation; `?ui=classic` and `?ui=next` provide a direct comparison and preserve the page query.

Do not call this a read-only switch. Changes made through either presentation are real changes to that installation. The local review uses copied configuration and a SQLite backup, separate cookie name, disabled background jobs, cached artwork and an outbound-denial harness. Those isolation measures are separate from UI selection.

The current UI work adds no schema migration. Future playback, acquisition and queue schemas must use explicit versioned migrations and restore tests. Classic presentation on a 1.0 binary is not a binary/database rollback to 0.1.

## Dedicated image and announcement

Proposed channel: a dedicated `1.0-preview` image tag plus immutable revision tags from this branch, never `latest` or the main development tag. An eventual manual preview workflow should build only the app and use its own concurrency/cache scope. The existing release workflow publishes `latest` for version tags, so do not use a `v1.0.0-*` tag without reviewing that workflow first.

Keep the stable 0.1 line available. A separately approved 0.1 maintenance release can announce the trial, link to the exact image and trial guide, explain limitations and invite feedback. Do not announce 1.0 as complete while the player and direct acquisition remain visual previews.

## Testing with an existing installation

Preferred UI comparison: run one candidate instance and switch presentations against its existing data after a restorable backup.

For stable and trial side by side:

1. Take a consistent SQLite backup through SQLite's backup mechanism, or stop the source before copying the database and any WAL state. Never mount one writable database directory into both running containers.
2. Copy the existing config and complete appdata into new trial-only config/data directories. Include artwork assets and other referenced files. A playlist export alone is not an installation backup and does not contain all listening, account or analysis data.
3. Use distinct container/project names, host ports, external hostnames/base URLs, session secrets and `SESSION_COOKIE_NAME`. Cookies are not separated by port on the same hostname. Check provider callbacks and webhooks against the trial URL.
4. Set `CURATORR_BACKGROUND_JOBS=false` before first startup. This blocks startup scheduling, catch-up and rescheduling; manual job/playlist actions are still real. It also prevents the startup Music Assistant poller. It does not block incoming webhooks or all remote HTTP requests.
5. Start with the trial disconnected from production webhook delivery and outbound services, or use separate provider test accounts/tokens and destinations. Copied credentials can still write to the same provider playlists, Lidarr and other services when a manual action is used. Separate appdata alone does not isolate these external effects.
6. Compare library/history totals, saved preferences, user scope, playlist contents and health against the backup. Review provider authentication and callback compatibility. Re-enable only the integrations needed for the test, with a single agreed writer for shared provider resources.

A UI trial has no automatic merge-back. Keep the stable instance authoritative during parallel testing. Before a final move, stop writers, take a fresh backup, migrate a fresh copy using the approved version, verify it, then change routing/webhook delivery. Preserve the old image and untouched backup. Trial listening/acquisition changes need an explicit conflict-aware export/import design before they can be merged into stable data.

## Listening Room player, planned for 1.0

The current route is a visual preview using the selected listener's real recent history as a sample queue. Play, volume, pin and exclude controls do not stream or mutate preferences. The page says so explicitly.

Implementation work still required: provider streaming and authorization for Plex/Jellyfin/Emby/Navidrome, codec/range/transcoding support, queue persistence, background navigation/player continuity, playback reporting and scrobbling, skip/completion semantics, accessible keyboard/media controls, volume handling and testing to prevent double-counting an existing playback source. Curatorr context should explain real selection evidence, not invent recommendation reasons.

## Optional direct slskd acquisition, planned for 1.0

The Discovery visual preview offers the existing Lidarr album route alongside proposed direct slskd tracks/albums. It does not query peers, connect to slskd or download files.

Implementation work still required: server-side slskd adapter and secret storage, explicit per-user permissions/approval, search and quality/file review, bounded download queue, progress/retry/cancellation, download-path confinement and filename handling, track/album identity matching, duplicate handling, import destinations and provider scan integration. Lidarr remains an option. Avoid competing with Lidarr for the same download/import, and establish one owner for each acquisition. Existing missing-track requests must keep their established behaviour.

Define supported library inputs, metadata tagging and scan semantics for each provider before calling single-track acquisition complete. Direct acquisition should only offer content the operator is authorised to obtain.

## Review gates

Before trial publication: complete local regression/browser checks, confirm there are no copied credentials or user databases in Git/Docker context, review image publishing triggers and provide tested backup/restore instructions. Before 1.0: integration tests for playback/acquisition, upgrade and rollback against representative copied installations, provider and role coverage, phone/desktop checks, and a documented cutover plan. User approval is still needed to publish or deploy.
