# Cross-page B consistency review, 21 December 2026

Local branch: `codex/1.0-ui-refresh`, checkout `C:/Users/micha/.codex/worktrees/curatorr-1.0/curatorr`. Application: http://127.0.0.1:17685/overview. Reference: unchanged approved B at localhost:17684. No commits, pushes, release or production operations.

## Changes

- Matched the B palette, top navigation height/spacing, Overview gutters and secondary-page collection typography, panels and table headings. Fixed Report's maximised gutter. Removed obsolete panel maximise/collapse controls on secondary destinations; operational controls remain.
- Server Settings now has main-page-style General, Library snapshot, URLs & access and Analysis tabs. Plex/source appears only in Connections, with All services, primary source, Tautulli, Music Assistant and Lidarr tabs. Curation and Activity also use tabs, with arrow/Home/End keyboard navigation. Native invalid-field handling reveals the relevant Server tab. Every original field and form remains in place with its owning form.
- Unified Activity: one Jobs introduction, aligned status/schedule/enable/run controls, secondary Plex backfill row, flat job groups and bottom save action. Logs has a normal form footer, flat timestamp/message/severity rows, and expandable metadata. About uses flat information/link rows and a Release history disclosure.
- Service save actions sit inside the final panel, within their original permission fieldsets. Standardised Settings typography, accent treatment, user rows and action sizing. Preserved native hidden states for mode-dependent Analysis fields. Appearance remains only light/dark and Violet/Teal/Blue/Amber.
- Corrected phone header height so the navigation row stays inside the header. Shared auth/setup typography and panel styling follow B. Fixed the error screen's oversized logo and horizontal overflow.

## Direct comparison

At 1280px, Overview, Report, Discovery, History, Playlists and Settings headings have the same horizontal positions and typography as B. Vertical position differs by one pixel due to the real administrator banner. Tracks retains the owner's requested 54px Playlists-sized heading instead of the prototype's original 32px heading. At 1920px, all seven main pages use the same content gutter. Neutral primary buttons, fresh icons, notifications/account controls, functional forms, requested playlist artwork/list/popup and four accent choices are deliberate owner-approved changes from the frozen prototype.

Artists, Missing Tracks, Requests, Blend, admin Users, legacy Dashboard and Listening Room have no separate B mockup; reviewed them together against its shared typography, spacing, surfaces and controls. Listening Room and direct acquisition remain visual previews, not implemented integrations.

## Validation

- Full Windows suite: 531 passed, zero failed (`tests-b-consistency.log` outside checkout). Final EJS/context-privacy/icon/job-gate checks: 5 passed. JavaScript syntax and `git diff --check` passed.
- Main fourteen routes, twelve Settings routes, health and Classic/New switching passed. Twenty-one isolated setup/provider/wizard examples returned 200 and loaded the shared styles.
- Browser reviewed all seven main B pages, secondary destinations, all twelve Settings tabs, Jellyfin/Emby/Navidrome source layouts, all four personal settings sections, and read-only setup/provider/wizard examples.
- Compared Classic/New form action, field name/tag/type and fieldset ownership arrays: all 17 server forms and 235 named fields match exactly. Local General rename/save/restore succeeded. Full private config comparison afterward reported no changed sections or General keys.
- Exercised Server tabs, Connections source/overview, keyboard tab navigation, History/Tracks empty search and reset, detail dialogs and Escape, playlist list/artwork/popup, log severity filtering, dark/light and accent switching. Restored the original Dark/Amber browser preference, Tracks Table and Playlists Artwork choices. Final browser console had no warnings/errors.
- Actual 390px emulation: every main/secondary page and every Settings tab had no document-wide horizontal overflow. Wide data tables/calendar retain internal horizontal scrolling. Final mobile header contains its entire navigation row; Analysis hides inactive custom-command fields. Also checked all seven main pages at actual 1920px. Cleared temporary emulation, closed QA tabs and left user tabs alone.

## Isolation

Existing copied-data preview is unchanged: loopback-only port 17685, background jobs disabled, integrations blocked. Source variants use private read-only render fixtures, not live provider changes. Private data/config and runner stay outside the checkout and Docker context. No live authentication, playback or acquisition was tested. No production modifications or deployment.

This supersedes earlier notes describing Settings section dropdowns, Plex in Server, or retained Classic appearance controls. The finished UI is ready for the owner's local review; it is not release approval.
