# Library review, 21 December 2026

Discovery committed locally as `a4e8ad6` on `codex/1.0-ui-refresh`. Only Discovery and its required shared dependencies were staged. The wider UI refresh remains in the working tree. Nothing pushed or deployed.

## Library implementation

- New UI navigation now says Library, with Tracks and Artists tabs at `/library`.
- Uses the existing approved B collection shell: heading scale, eyebrow, tabs, artwork, search toolbar, table card, neutral buttons, status badges and pagination. Shared styles keep both tabs aligned with Playlists.
- Tracks retains the full library, your listening and unplayed scopes; artwork/table views; search; status filters; sorting; twenty-row pagination; details; pin and exclusion controls. Scopes now occupy a toolbar selector so the section tabs remain Tracks/Artists.
- Artists retains selected-listener plays, skips, consecutive skips, existing tier calculation, artist details and reset skips. Search includes artist names and tier labels. All/Played/Skipped/Belter filters, five sorts, both directions and twenty-row pagination cover the original table controls. Removed the old 500-profile display cap.
- Artist scope is explicit: stored listening profiles for the selected listener, rather than every catalogue artist. No selected listener produces an empty list rather than aggregate records.
- Legacy `/tracks` and `/artists` links redirect with query filters preserved. Classic retains its existing pages. Artists is removed from More pages only in the new UI.
- No playlist generation, ranking, provider integration, schema or production configuration changes.

## Validation

- Full Windows suite: **578/578 passed**, zero failures. Log: `ui-implementation/library-tests.log`.
- New regression cases cover 523 profiles, search beyond page one, all filters/sorts, invalid input, pagination, selected listener isolation, legacy URL queries and Classic return routes.
- In-memory database test proves skip reset keeps listening totals, other listeners and manual exclusions intact; the existing reset behavior also removes automatic exclusion.
- Browser tested real copied data: 35,158 tracks, 1,363 heard, 33,795 unplayed; 307 artist profiles, search/empty results, all activity filters, sorting and pagination, both track views and track detail drawer.
- Artist details and reset success/error paths checked using actual templates/scripts against a disconnected synthetic fixture on port 17687. The copied preview blocks external provider calls; no claim of live provider verification. Synthetic reset kept 12 plays/5 skips, cleared only the streak, and the failed action displayed a recoverable error. Fixture stopped afterward.
- Visually checked 390/768/1440 layouts and light/dark themes. Artist table scrolls horizontally within its card on mobile; the document does not overflow. Theme and viewport restored. Classic Artists and return to Library verified in browser. No console errors on the final Library page.
- Relevant whitespace checks passed, index empty. Library changes remain uncommitted for review.

Review: http://127.0.0.1:17685/library?tab=artists

Isolated preview PID `149572` after restart. Verify its command includes `audit-artwork-preload.mjs` and `run-ui-1.mjs` before any future stop. Owner builder drafts in tabs 52/53 preserved; review Library in tab 60. No deployment or release.
