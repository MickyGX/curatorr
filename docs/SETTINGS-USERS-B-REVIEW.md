# Users in Settings, 21 December 2026

Blend committed locally as **55888d1** on `codex/1.0-ui-refresh`. Only the reviewed Blend integration and its required Playlists components were staged. The wider shared UI work remains uncommitted. Nothing pushed or deployed.

## Users implementation

- The B Settings category is now Users, with Overview, Local accounts and Media server access tabs. Users is removed from More pages in the new UI. `/admin/users` redirects to `/settings?tab=users&section=overview` for administrators using the new UI; Classic retains its original page.
- Overview reuses `buildAdminUsersPageData`, with an administrator-only, wizard-protected, read-only partial endpoint. It loads on demand when the overview opens. Non-admin/co-admin requests return 403 and co-admins do not receive an Overview tab. Existing Settings and account mutation permissions are unchanged.
- The refreshed B overview has search, role filters, 7d/30d/all-time periods, every original metric sort, direction, twenty-profile pages and accessible profile dialogs. Preserves plays, skip rates, unique artists/tracks, top artist, listening time, playlist breakdown/drafts, Lidarr totals including unknown track counts, activity/sync, sign-ins and home-account status.
- Aggregate active-listener/play counts follow the selected period. Summary retains total profiles, total playlists and Lidarr artists/albums/tracks. Table now shows the main facts; full original details remain in profile dialogs.
- Local accounts retains the existing add/role-save/delete forms, password validation, CSRF tokens and owner/current-session protections. Media server access retains user fetching, sorting, role saving and Plex fallback-password removal. All media access cards, including fallback-password controls, are grouped together.
- Clear wording distinguishes Curatorr access accounts, saved server connections and music listener profiles. Shared B panels, typography, neutral buttons, responsive tables and tabs are reused. No schema, scoring, playlist generation, credentials, role grants or production settings changed.

## Verification

- Full Windows suite **585/585 passed**, zero failures. Log `ui-implementation/settings-users-tests.log`. Final focused template/security/model checks also passed after presentation refinements.
- Added regression cases for search beyond the first page, role/period filters, every retained numeric/sign-in sort, pagination, unknown track accounting, safe serialization of script-closing characters, and actual administrator-only route middleware. Helper output excludes password hashes/salts.
- Browser checked real copied data: 33 listener profiles, 2 active in 30d, 1,092 plays in 30d, 50 playlists and 126/181/2,824 Lidarr additions. Period switching gives 223 plays in 7d. MickyGX profile retains 148/381/2,895 plays, 14%/10%/12% skips, playlist/Lidarr breakdowns and activity details.
- Search, empty roles, header sorting, paging 21–33, full profile dialog/close/focus, all three subtabs, Settings category round trip, setup-admin delete protection, retained form action/fields/CSRF, 390px mobile and light/dark tested. No horizontal page overflow; wide tables scroll inside their cards. Theme and viewport restored.
- Synthetic read-only fixture verified load failure/retry, fallback-password grouping and co-admin tab restriction. No account mutations or provider calls were made. The copied preview blocks live provider requests, so Media server access correctly shows its fetch failure state; successful live provider fetching was not asserted.
- Classic Users and Preview new UI return path tested. Final Users page has no console errors. Relevant diff checks pass and index is empty.

Review: http://127.0.0.1:17685/settings?tab=users&section=overview

Isolated preview PID **171072**; verify its command contains both `audit-artwork-preload.mjs` and `run-ui-1.mjs` before stopping. Review tab65; owner builder drafts52/53 preserved. Temporary QA tabs66/67 closed, synthetic fixture stopped. Users changes remain uncommitted for review. No deployment, release, tag or push.
