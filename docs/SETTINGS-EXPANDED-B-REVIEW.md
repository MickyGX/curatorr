# Expanded Settings review and reorganisation, 21 December 2026

Local-only work on `codex/1.0-ui-refresh` in `C:/Users/micha/.codex/worktrees/curatorr-1.0/curatorr`. Preview: http://127.0.0.1:17685/settings?tab=smart-playlist. No commit, push, release or production operation.

The owner found issues hidden behind the previous collapsed Settings review. This pass explicitly expanded every available disclosure in each visible Settings view. It supersedes the earlier six-category layout and the long Curation/Jobs pages.

## Structure

- Seven top-level categories: Server, Connections, Curation, People, Jobs, Activity, Appearance. B-style category cards use four columns on desktop, three on intermediate widths and two on phones.
- Jobs has Overview, Library, Listening history, Track metadata and analysis, Discovery and Lidarr, Playlists, and Plex-only Tools tabs. The overview links to each actual group and shows stored job/failure counts. Group descriptions and every individual About this job disclosure were expanded. Schedule controls and the original shared form are retained. Save schedules explicitly applies to all groups. Sequence feedback remains visible across tabs. Playlist account maintenance lives under Tools.
- Curation has Defaults, Listening rules, Playlist types, Imports, Watch folder, Global playlists and Discovery tabs. Playlist types has Daily Mix, Curatorr, Crescive and Curative tabs. Removed nested adapter disclosures and duplicate headings. Retained starting-position wording for Crescive/Curative, original form boundaries, preset behaviour and exclusion controls. Save scope is explicit: Defaults/Listening rules together, and all four generated types together.
- The obsolete hidden global builder stays hidden. Existing global playlist enable/edit/delete controls remain; creation/editing use the existing shared playlist wizard. Global Edit was opened and cancelled without saving.
- Expanded controls use consistent grids, percentage units, explanatory text, table surfaces, headings and footers. Added accessible names for dynamically created exclusion-rule controls. Corrected release-detail dialogs, including light-theme contrast and their body-level portal placement.

Implementation: existing `b-parity.js` and `settings-b.js` retain normal category/source behaviour; new `settings-b-structure.js` organises task tabs without changing endpoints. New `styles-settings-expanded-b.css` handles the expanded views. Existing forms, CSRF inputs, permission fieldsets, DOM IDs and action handlers remain.

## Verification

- Full Windows suite: 531 passed, zero failed (`tests-settings-expanded-b.log` outside checkout). Final template/context/icon/job-gate checks: 5 passed. JavaScript syntax and diff whitespace checks passed.
- Compared Classic and revised form action/field name/tag/type/fieldset arrays: all 17 forms and 235 named fields match exactly. Successful Jobs controls retain the same names and values, including hidden groups.
- Explicitly expanded each generated playlist type's help and exclusion filters, all five job groups' individual descriptions, job run-all explanation, release history, log metadata, and every other available disclosure. Reviewed all Server tabs, all services, People, Appearance and four personal settings sections. Checked Jellyfin/Emby/Navidrome source render fixtures; Plex-only Tools is correctly absent for those sources.
- Exercised preset changes updating the separate Listening rules tab, unsaved enable state surviving type-tab changes, exclusion-rule add/remove, custom/sidecar conditional fields, keyboard arrow/Home/End tabs, global Edit/Cancel, release dialog open/close in both modes and metadata expansion. Temporary edits were discarded/restored. No job runs or integration/account changes were performed.
- At actual 390px width, every expanded Curation view and every Jobs tab had no document-wide horizontal overflow. Wide scoring tables retain internal horizontal scrolling. Normal 1280px desktop viewport restored. Original Dark/Amber preference restored. Final browser console had no errors/warnings; QA tab closed, user tabs untouched.

Private copied data, isolated runner, jobs-off/outbound-blocked environment remain outside the checkout and Docker context. This is ready for the owner's local review, not release/deployment approval.
