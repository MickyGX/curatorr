# Local playlist builder review, 21 December 2026

Implemented in `codex/1.0-ui-refresh` at `C:/Users/micha/.codex/worktrees/curatorr-1.0/curatorr`. Review at http://127.0.0.1:17685/playlists. Local only: no deployment, commit, push or release.

## Final layout

Five steps: Starting point, Music, Filters, Mix, Review & save. Personal, Blend and Global remain prominent in Starting point. Combined skips Music and Filters, matching the existing generator. The existing builder remains available, with unsaved settings transferred in both directions.

Starting point, Music and Filter categories use the same illustrated card component, spacing, image dimensions, selection border and typography. Filters offers one focused group at a time, searchable Include/Exclude rows, Selected-only mode and incremental loading. No giant wall of hundreds of chips.

All existing fields are mapped to the retained wizard's canonical serializers: 10 starting points, saved templates, seven audio profiles plus unrestricted, audio ranges and Camelot controls, 11 content/tier/rating groups, matching modes, listening history, added/release dates, seasonal rules, blend listeners and modes, Combined sources, caps, 13 sorts, four final orders, popularity, seven duplicate/version preferences, folder and cleanup filters, import controls, artwork and schedules. Global uses the server's global rebuild job.

The sidebar samples 12 random tracks from the actual filtered and capped playlist selection, with existing artwork proxies. Refreshing the sample does not save or sync anything. Empty selections show no examples.

## Artwork

All 23 assets are 768 × 512 WebP, each below 100 KB. The six supplied preset images retain centred cover cropping and gradient loading fallbacks, without decorative overlays. New supporting artwork follows the same cinematic series. Favourites has a heart-shaped record centre; New Music has a FRESH BEATS graffiti sticker; Random uses shuffle arrows. Filters now use literal genre sleeves, catalogue labels, headphones, a calendar and organised library dividers. Seasonal retains its winter image.

Prompts, source image paths and optimized sizes for the latest eight changes are recorded in `builder-preview/artwork/revision-manifest.json` in the working workspace. Original generated files remain intact.

## Validation

- Full Windows suite: 570 passed, zero failed. Run with normal process permissions; sandboxed Python launch was blocked by EACCES. Evidence: `ui-implementation/playlist-builder-full-tests-normal.log`.
- Final targeted suite: 39 passed, zero failed. Covers all populated adapter fields, every blend mode, all sort/final-order choices, Combined, import context, bounded actual-selection sampling, no preview DB writes, admin boundaries, personal create/edit, empty drafts, Global create/update, templates and preservation of metadata/date/seasonal fields.
- Browser: created a uniquely named local QA playlist, saved/updated a template, reopened the playlist, changed its cap from 50 to 12 and verified persistence; switched to the retained builder and back with the 12-track setup preserved. Removed only those QA records afterward.
- Browser: confirmed all revised images load, centred cover cropping, identical 12px card padding, and Filters/Music fit a 390px viewport with no horizontal overflow. Temporary viewport override cleared. No browser console errors in the QA tab.
- Generation service and DB module are unchanged. Global save validation was corrected to retain already-supported album metadata, date/seasonal fields and new sort values; generation algorithms were not rewritten.

Provider calls and background jobs remain blocked in this isolated fixture. Real Plex/Jellyfin/Emby/Navidrome sync was not tested or deployed. A failed blocked provider sync may leave a local playlist draft; that does not establish provider interoperability.

Blend correction: selected users affect ranking AND the existing personal sync path syncs copies for owner and selected listeners. The older preview's statement that no copy is sent to selected users was incorrect and is superseded.

The user's unsaved review draft in tab 52 was preserved. QA used separate tab 53. The isolated server PID after restart was 103392; verify its command line before stopping. Launch using `node start-ui-1.cjs` from the workspace.

## Full option audit follow-up, 21 December 2026

User requested a fresh review of every step and expanded option. Used separate temporary QA tab 55, preserving the owner's drafts in tabs 52 and 53. No production connection, deployment, commit or release.

Browser exercised all 10 starting points; Combined source selection and skipped steps; Personal, Blend and Global; all four blend modes; all seven audio profiles plus unrestricted; suggestion apply/remove; six numeric audio bounds and four Camelot modes. Exercised all 11 content/tier/rating groups with Include, Exclude, Any/All where applicable, Selected-only, search, no-match search and pagination. Tested every listening/date mode, date/year fields, all four seasonal lists and matching modes; folder search, browse, parent and inclusion/exclusion; every cleanup field, all 10 operators, case sensitivity and rule add/remove. Tested all 13 selectable sorts, four final orders, three album-popularity choices, six overall-popularity choices, custom percentile, all caps and seven duplicate/version switches.

Expanded and reviewed every new-builder disclosure: audio fine tuning, folder selectors, cleanup rules, popularity, template management and duplicate report. Tested CSV download and copy; verified the downloaded header and restored the previous clipboard after the copy test. Tested all rebuild schedules and artwork modes, including actual local WebP upload and preservation across editor switches.

Compared a 54-row fully populated review before/after switching to the retained builder and back. Also navigated every retained-builder step and verified edits made there return correctly: audio bounds, release year, max tracks, duplicate preference, included folder, finish name and schedule. Imported Brit Pop conversion was previewed without saving or deleting the import; both inferred-content actions and keep-original true/false survived the round trip.

Saved, updated and reloaded a uniquely named QA template; tested cancelling deletion. Verified zero-match Create is blocked, saved an empty draft, reopened it and checked its release-year filter. Removed exactly that QA draft and template afterward. Tested unsaved confirmation Keep editing/Discard, Escape, and arrow/End navigation for Filter category tabs.

Corrections from this audit:

- Retained template refresh now recognises built-in starting points through its existing registry. Previously API-only matching reset Combined to Custom, losing source selections. Added a regression for every built-in ID.
- Retained audio inputs render zero bounds as zero, so switching does not blank them.
- Restored Use recommended chips and Use all detected chips in Filters for imported starting points.
- Date windows populate the same 30/90/365-day defaults as the retained wizard.
- Inherited ordering values remain visible as saved options rather than falsely showing the first dropdown option; built-in starters no longer appear as unnamed saved templates.
- Image frames use the artwork's 3:2 ratio. Grid children and long sidebar names are constrained, fixing a real-data mobile overflow.

Final validation: full Windows suite 571/571, no failures (`ui-implementation/playlist-builder-review-tests.log`); playlist EJS compiles, JavaScript syntax and Git whitespace checks pass, generation service/DB files remain unchanged. Browser console had no errors. At 390px every step with disclosures open, including folders and a cleanup rule, has modal scrollWidth 390. Also checked all five steps at 768, 1440 and 1920px without horizontal overflow. Viewport override cleared and temporary QA tab closed.

Remaining boundary: provider sync is deliberately blocked in the isolated instance. These results validate local UI, adapter, API and generation selection behavior, not a live provider sync.
