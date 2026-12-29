# Consolidated Discovery, 21 December 2026

Local implementation on `codex/1.0-ui-refresh`, following the committed playlist builder (`75448ae`). Discovery changes are uncommitted. No push, tag, release, deployment or production modification.

Review: http://127.0.0.1:17685/discover

## Structure and retained features

- **For you** keeps the approved B artwork hero, unheard albums, rediscovery tracks and stored recommendations. Adds the shared section tabs and a recently-acquired album collection, distinct from albums this listener has not heard.
- **Search** brings the existing artist search, album browser, Curatorr pick, multi-album selection, add/queue actions, album exclusion, quotas and artist recommendation actions into the new shell. Configured trending/similar tools remain in an expandable section. Direct slskd stays an explicitly disconnected visual preview.
- **Missing** retains track/artist/album/source-playlist context, search/status/playlist filtering, sorting, selection, queue/retry/force search, and rematching.
- **Requests** retains request states, source, failure detail, search/status filtering, sorting, selection, retry/force search and remove-from-Curatorr confirmation. Existing ownership/role/quota checks remain in the API services.

The Missing and Requests tables use the same established controller and shared markup as Classic, with B fonts, colours, neutral actions, rounded table cards and restrained status badges. New-UI tables initially show 50 rows and have Show more; the page scrolls normally rather than inheriting the old vertical table scroller. Horizontal table scrolling is confined to the table on narrow screens. Removed old collapsible-panel chrome from these new views.

Old `/missing-tracks`, `/lidarr-requests` and `/discover?tools=1` URLs redirect into the appropriate Discovery tab in the new UI. Classic retains its pages. Contextual `playlist`, `q` and `status` parameters are safely carried over and applied. Selected imported playlists now offer **This playlist in Discovery**, which preselects that playlist's Missing view. Missing/Requests no longer appear as duplicate More pages entries in the new navigation.

Search and acquisition scripts were extracted from the existing tools, rather than replaced with a new acquisition implementation. Fixed an acquisition-preview script error caused by the compact dialog having no opener, added explicit Search result headings, and corrected the primary-button hover and result-title contrast.

## Validation

- Full Windows suite: **574 passed, zero failed**, log `ui-implementation/discovery-workspace-tests.log` (77 seconds).
- Focused navigation/template/acquisition/rematch tests: **48 passed**. Final post-polish template/navigation checks: **6 passed**. JavaScript syntax and Git whitespace checks pass.
- Browser with real copied data: all four tabs, 296 Missing rows, 29 requests, status/playlist/search filters, sorting, selection, 50-row batches/Show more, no-match state and playlist deep-link retention. Brit Pop handoff correctly selects its 23 Missing rows; Oasis search gives five. These counts describe the snapshot, not production.
- Browser verified legacy redirects, Classic Missing and Classic Discovery rendering, dark/light controls and readable light table colours. Original dark mode and new-UI preference restored.
- Responsive browser checks across all four tabs at 390, 768 and 1440 pixels: no horizontal page overflow. Narrow tables scroll within their own containers.
- A separate **synthetic, memory-only fixture** on port 17687 tested enabled Search controls, short/empty/error/success queries, automatic album preview, single and multi-album add/queue, selection clear, request retry/force search, missing-track bulk queue and rematch, and cancelling removal. Verified exact submitted payloads. It loads the actual shared templates/scripts, contains no copied credentials/config/database, and cannot contact a provider. Also checked populated Search results at 390px and corrected their text contrast.
- The existing slskd preview opens, switches routes and explains that no search or download is sent. No actual direct acquisition implementation was added.

Real provider calls remain blocked in the review instance. No live Lidarr search, download, rematch sync or request deletion was performed. The copied instance's acquisition actions remain disabled where the selected role disallows them; this is preserved behaviour, not a new permission grant.

## Local state

Main preview was restarted only to load the route changes, PID **174476**. Verify its command line before stopping; launch from the workspace with `node start-ui-1.cjs`. Background jobs remain disabled. The disconnected fixture is temporary and is stopped after QA. Original user playlist-builder drafts were left untouched.

Implementation/backups are under workspace `ui-implementation/`: `discovery-workspace-before/`, integration scripts, source styles/templates and the synthetic fixture. Do not rerun the one-time installer or finish script; subsequent refinements are already applied. Existing wider 1.0 UI changes are preserved.
