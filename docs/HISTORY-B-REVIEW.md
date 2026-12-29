# History B correction, 21 December 2026

History now uses dedicated `history-b.ejs`, `partials/history-b-content.ejs`, `styles-history-b.css` and `history-b.js`. Component declarations and breakpoints are extracted directly from the approved B reference. This is a page-specific correction. Do not infer that the remaining pages have completed the same exact review.

The composition is B's journal heading, period control, four metrics, integrated search/outcome toolbar, day headings, artwork-led event rows, 30-event paging and counting explanation. Removed the duplicated grouped-history disclosure from the New UI. Classic retains its existing grouped history separately. Current track ratings were omitted because this page describes recorded events; skips are explicitly not a dislike rating.

At 1280px, both reference and application measured: intro 1197x178, metrics 1197x127, toolbar 1196x62, table headings 1196x44, day heading 1196x53 and event rows 1196x72. Spacing and grid columns match. Application content starts 3px earlier because of the existing shared shell. The reference's snapshot footer/design switcher are excluded. Listening values use the current bounded rolling date range rather than a frozen prototype date.

Opening any row now shows that specific event's stored start time, duration, source and outcome, plus a local artist-search link. This replaces the unrelated live track metadata action. B's popup typography/surfaces are retained, with 140px artwork so all details fit instead of the reference's oversized scrolling image. Native dialog supplies focus containment and Escape; closing returns focus to the event row. Actions remain neutral as requested earlier.

Search updates after typing, keeps the caret/focus and cancels superseded requests. Outcome/period changes reset paging; metrics and all pages use the same filtered collection. URLs preserve filters and support browser back/forward. The GET form works without JavaScript. Announced result counts are visually hidden so they do not duplicate the visible footer; request failures remain visible.

Browser verified direct desktop geometry, paging, literal artist search, skipped and not-skipped filters, all three periods, no-match state and clearing filters, popup details, Escape/focus restoration and light/dark styles. The period selections retain searches and outcomes. Unit tests cover listener/future exclusion, literal wildcard escaping, page clamping, stable tie ordering across the 30-row page boundary, album search, missing duration/skip values and invalid inputs. Mobile browser validation is not claimed; extracted B responsive rules are retained.

Main routes, all twelve Settings tabs and health returned 200; Classic/New switching passed. Current isolated runner PID 195104, verify its command before stopping. Private copied data and harness remain outside the checkout, outbound integrations blocked and background jobs disabled.

Local review: http://127.0.0.1:17685/history. No commit, push, release, deployment or production change.

Final validation: full Windows suite **524/524 passed**, zero failures (tests-history-b.log). Final event-to-library link confirmed Nickelback search, no browser console errors, dark theme restored, QA tabs closed. Git diff --check passed.
