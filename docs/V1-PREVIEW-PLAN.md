# Curatorr 1.0 trial and migration plan

Status, 23 December 2026: stable 0.1.123 and the dedicated public preview are published. The current verified preview is `1.0.0-preview.cf4bcd140260`. PR #219 remains unmerged on its dedicated 1.0 branch. The local launch pack and feedback-round drafts are prepared for review; further publication, deployment, merge and release actions require separate approval.

## Two experiences, one installation

The Classic / New UI switch changes a browser preference cookie. Both presentations use the same authenticated session, data, permissions, routes and settings. It does not create another music identity or migrate a database. Existing artist, history, playlist and provider features remain available. The new branch defaults to the new presentation; `?ui=classic` and `?ui=next` provide a direct comparison and preserve the page query.

Do not call this a read-only switch. Changes made through either presentation are real changes to that installation. The local review uses copied configuration and a SQLite backup, separate cookie name, disabled background jobs, cached artwork and an outbound-denial harness. Those isolation measures are separate from UI selection.

The candidate adds local player-session and per-listener rating storage. A copied-data upgrade and database rollback rehearsal is recorded in the release-readiness checklist. Future schema changes need restore tests. Classic presentation on a 1.0 binary is not a binary/database rollback to 0.1.

## Dedicated image and announcement

Published preview channel: a dedicated `1.0-preview` image tag plus immutable revision tags from this branch, never `latest` or the main development tag. The dedicated manual preview workflow builds only the app with its own concurrency/cache scope. The existing release workflow publishes `latest` for version tags, so do not use a `v1.0.0-*` tag without reviewing that workflow first.

Keep the stable 0.1 line available. Stable 0.1.123 has shipped with backup/restore and preview guidance. Follow-up launch copy should link to the current verified image and trial guide, explain limitations and invite feedback. Announce only the verified capability set. Direct acquisition is fixture-tested with a real-service integration gate, and the player still has explicit audio/device gates.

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

## Listening Room player

Plex playback is functional with own-account direct streams, a navigation-persistent engine, queue editing, radio policies, sonic suggestions where available, local history, stars/favourites and bounded memory preparation. Curatorr administrator preview mode cannot borrow the Plex owner's credentials. Queue restoration requires explicit Play. The preview keeps provider playlist writes and Plex timeline reporting disabled; local history remains in the preview copy.

Sleep timers and optional track/album loudness attenuation are implemented in the preview; completed local/device checks and remaining limits are recorded in the review checklist. Optional prepared gapless/crossfade is available for files that fit bounded browser memory; direct streaming remains the default and fallback. Optional equaliser, prepared-only measured waveforms and own-Plex plain/timed lyrics are implemented. Persistent offline downloads, non-Plex playback and remote-output parity remain unimplemented. See the [review and release-readiness checklist](1.0-REVIEW-CHECKLIST.md) for the exact evidence and open gates.

## Optional direct slskd acquisition

Implemented opt-in search, file/quality review, owned batches, progress/retry/cancellation and explicit confined import. The preview uses generated audio on an isolated service. No production slskd or competing Lidarr writer is enabled. Provider scanning stays manual. Successful authorised peer transfer and recording identity/tagging remain open integration gates. See [configuration, validation and rollback](1.0-ACQUISITION-PREVIEW.md).

## Review gates

Completed preview-publication checks are recorded in the dated release verification records. For each later preview update, check affected behaviour, copied-data/privacy boundaries, publishing triggers and current backup/rollback instructions. Before stable 1.0: integration tests for playback/acquisition, upgrade and rollback against representative copied installations, provider and role coverage, phone/desktop checks, and a documented cutover plan. User approval is still needed to publish or deploy.


Current public installation, source/account scope and rollback instructions: [first public preview guide](1.0-PUBLIC-PREVIEW.md). Full browser upload/restore and automatic Docker restart passed on the isolated QNAP preview on 23 December; the previous image and matching stopped-container backup remain available. This records the completed restore/restart test. Z Fold lock/background, media controls, interruption and reconnect/resume checks completed; broader mobile/device certification remains outside that evidence.
