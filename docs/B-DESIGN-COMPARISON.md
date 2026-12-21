# B design comparison, 21 December 2026

Reference: the unchanged, approved B prototype at localhost:17684. Implementation: the isolated application at 127.0.0.1:17685, branch `codex/1.0-ui-refresh`. All work remains local and uncommitted. No release, push, image publication or production deployment.

The first implementation retained too much Classic structure. This pass restores B's page composition and interactions, rather than considering shared CSS alone sufficient.

| Page | B composition implemented and compared |
| --- | --- |
| Overview | Two-column editorial introduction, six-image artist mosaic, unplayed-library action, period selector, four listening metrics, artist artwork row, rediscovery. Existing recent listening, album/track/playlist rankings remain below. Lifetime/member/top-track information is available in a disclosure. |
| Report | Two-line period heading, split leading-artist/four-image feature, shared event metrics, daily activity, observations, album gallery, rotation changes and counting/source explanation. Heatmap and simplified clock form the first graphic pair; audio profile and decades/tags form the second. Independent 52-week calendar follows. Original weekly comparison, rankings, behavioural fingerprint and charts remain in More listening details. |
| Discovery | Artwork fan, unheard-library action, section links, unheard album gallery, rediscovery and two-column artist recommendation cards. Existing carousel, pipeline actions, manual discovery and acquisition preview remain available. The acquisition preview no longer displaces the B introduction. |
| Tracks | Library-first order, simple Tracks heading, collection tabs, full-library search/status/sort controls, large artwork gallery and table alternative. Existing suggestions follow the library; pin/exclude and original actions remain. |
| History | Two-line journal heading, period controls, four metrics, UTC day groups, artwork and track/artist identity, duration and source/outcome. Full-collection search and outcome filtering with 50-event paging. Original repeat-play grouping, ratings and column sorting remain in a separate disclosure. |
| Playlists | Two-line heading and build action, active/generated/missing summary, All/Generated/Imported/Shared/Needs attention tabs, search and Artwork (Cards)/List controls on one toolbar, sort and existing actions. Artwork gallery and artwork-led list both open the same popup. Popup contains artwork, requested compact stats and blended rating, actions, and the B-style artwork/track/artist list. One scroll inside the popup, no additional bounded track scroller. |
| Settings | Six category cards: Server, Connections, Curation, People, Activity, Appearance. Only the relevant detailed settings navigation is shown. Connections has the B service overview with Details actions. Server identity includes the read-only primary source and account/sign-in explanation. Analysis and detailed curation controls use progressive disclosure. All actual form fields, action URLs, CSRF inputs and permission branches are retained. |

## Pages without a separate B mockup

Artists, Missing Tracks, Requests, Blend, Users and the legacy Dashboard use the same shell, neutral actions, spacious tables, metrics, typography and surfaces. Their operational features remain available. Playlist-only adapters are explicitly scoped to Playlists so Blend retains its own identity and behaviour.

Personal Settings uses Account, Music, Connections and Appearance sections. Corrected a misplaced wrapper introduced by the earlier UI work: both artist-filter groups and their save button now remain in the same form, and every personal settings card remains inside the page. No preference values were changed by this correction.

Setup, both six-step wizards, provider sign-in, Plex Home/PIN/callback and error screens retain their existing flows with the shared B authentication presentation. Listening Room and direct slskd acquisition remain explicitly visual previews.

## Deliberate differences from the demonstration

- Neutral action buttons follow the owner's later request to replace purple buttons.
- The real application exposes existing operational actions and settings that the read-only prototype only demonstrated. These are kept in the corresponding category or in labelled additional/advanced sections.
- Playlists retains the owner's requested artwork/list choice, compact right-hand stats and one rating aggregated from its tracks. The owner's latest preference for B's popup supersedes the earlier full-page detail experiment.
- Counts use real listener-scoped data and current application time. The frozen prototype uses its fixed snapshot boundary, so ties, date labels and comparison percentages can differ.
- The isolated review harness selects real unheard albums with artwork in its offline cache, matching the original prototype's sampling approach. Artist artwork can fall back to cached album artwork from that same artist. This harness and private data are outside the checkout and Docker context.

## Verification

- Full Windows suite: **516 passed, zero failed**, `tests-b-parity.log` in the external review workspace. Current focused editorial/history/library/report/template checks: **9 passed** after the final calendar change.
- HTTP checks: all 14 application destinations, all 12 settings sections exposed by this Plex fixture, health, Classic/New switching, and 21 isolated setup/provider/wizard examples succeeded.
- Browser comparisons used the original B pages for Overview, Report (including graphics), Discovery, Tracks, History, Playlists and Settings.
- Reviewed every additional application destination and the setup/provider/wizard examples. Checked mobile document bounds at 390px and desktop layouts at 1072px and 1440px. Corrected mobile Curation-table/builder overflow and inherited carousel widths.
- Exercised History outcomes, Report period synchronisation, Tracks gallery/table selection, playlist collection filtering in both modes, correct filtered list counts, selection from both modes, popup Escape/close, retained Edit/Cancel, and settings category/service/advanced controls. Popup mobile width fits the viewport; track rows have no independent vertical scroller.
- Retained form ownership was checked in the browser, including both artist-filter groups and advanced curation inputs.
- Final Overview browser console showed no errors. JavaScript syntax checks and `git diff --check` passed. Main checkout remains clean.

These checks do not assert live provider authentication, playback or slskd acquisition. Upstream calls remain blocked in the local fixture. Production was not changed.
