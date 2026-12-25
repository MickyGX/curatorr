# New UI local review

The Listening Room direction is implemented on `codex/1.0-ui-refresh`. Package and release version remain unchanged. No production update, push, release or image publication has been performed.

## Scope

All top-level app templates support Classic and New UI. The shared shell uses full-width layout, icon navigation that expands inline on hover/focus, clearer account context, consistent surfaces, readable collection rows and neutral utility controls. Existing page routes, forms, action handlers, permissions and provider flows remain in use.

The new Tracks experience adds full-library search, listening/unplayed collections, server paging and collection-wide sorting, with artwork and table views. Classic retains its original track presentation.

Report preserves existing rankings, clocks, ratios, behavioural fingerprint, tags, decade views, activity calendar and period controls. Additional views show UTC weekday/hour activity, audio averages against the previous period, release decades and genres with metadata coverage.

Playlists has a full-page card gallery and artwork-led list rows. Search, Cards/List and utility actions share the desktop toolbar. Either selection opens one focused block with artwork left, compact title/stats/actions right and the existing track contents underneath. The legacy automatic carousel collapse is disabled in New UI; manual panel collapse and Classic behaviour remain available. Back restores the collection and its search/view state.

Playlist insights are read-only, owner checked and scoped to the selected listener. They show recorded played percentage, stored runtime with coverage, artists, missing tracks, pin/exclude counts, update date and one blended rating. Played means at least one non-skipped event. The rating is a new normalization of existing Curatorr categories: Belter 10, Decent 7.5, Half decent 2.5, Skip 0, equally averaged per rated track. Unranked tracks are excluded, and rated coverage is exposed. Repeated listens do not multiply a track's rating weight.

Listening Room playback and direct slskd acquisition are explicitly labelled visual previews. They do not stream audio, search peers, download content or mutate preferences. Their implementation and release/migration requirements are recorded in [V1-PREVIEW-PLAN.md](V1-PREVIEW-PLAN.md).

## Local checks

- Full Windows regression suite passed 512 tests. Focused checks additionally passed after the final blended-rating and layout adjustments.
- New tests cover listener isolation, future event exclusion, malformed/missing metadata, full-library search outside the first page, escaping and sorting, UI preference cookies, ownership checks, skip-only listening, duration coverage, blended ratings, empty playlists and disabled trial scheduling.
- All EJS screens compile; a check requires every top-level body to support UI selection.
- HTTP checks passed for the main app pages, 12 Settings sections and health. Read-only examples render setup, all six server/personal wizard stages, provider sign-in, Plex Home/PIN/callback and error screens.
- Browser checks covered the main pages, Settings categories, appearance controls, real artwork, account menu, Classic/New switching without an identity change, search and artwork/table modes, local pin/exclude round trips with states restored, playlist list/card selection, contents and edit/cancel actions.
- Regression checked cards and list rows after page scrolling. The collection stays expanded and visible. Checked the toolbar alignment, inline nav movement and the selected playlist's complete summary ending at the artwork's bottom edge.
- Responsive checks at 390px and wider desktop widths. Main pages do not overflow horizontally; wide data and activity charts may scroll within their own regions. Temporary viewport overrides were reset.

## Isolation and practical limits

Review data is a separate SQLite backup and copied configuration. The private review harness binds loopback, uses its own session cookie, disables background jobs, blocks outbound connections and serves existing cached artwork. It can serve scoped stored playlist contents while a provider is disconnected. That harness and private data are outside the application checkout and Docker context.

Artwork is a selected cache. Missing cached art is not evidence of a production artwork failure. Provider sign-in examples are visual checks, not proof of real external authentication. Live playlist delivery, external writes and provider-specific end-to-end playback/acquisition have not been tested by this UI review. A UI switch itself is not read-only and is not a database or binary rollback.

### Continuous playlist scrolling
The new focused playlist detail uses document scrolling instead of the inherited bounded track scroller. Artwork and statistics scroll away; the track toolbar and column headings remain sticky. Responsive toolbar wrapping and compact mobile track rows were checked at 390px, with no horizontal document overflow. Desktop sticky controls align beneath navigation. Manual track collapse and expand remain functional. Verified the document scrolls while the track container retains scrollTop zero.

## Approved B comparison correction, 21 December

See `B-DESIGN-COMPARISON.md` for the page-by-page comparison and current interaction contract. This supersedes the earlier full-page playlist detail/continuous-document-scroll experiment: the owner's latest instruction restores B's popup, with artwork/list choice and requested right-hand stats. Overview, Report, Discovery, Tracks, History and Settings were restructured against the reference, not merely reskinned. Full Windows suite 516/516 passed; final focused data/report/template checks 9/9 passed. Current route/examples checks passed. No production changes.
