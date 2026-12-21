# Report B correction, 21 December 2026

Report now renders a dedicated `report-b.ejs` page and `partials/report-b-content.ejs`, with `styles-report-b.css` extracted and scoped from the approved B reference. Classic Report remains separate. This is a page-specific correction, not approval of other pages.

The composition matches B: artist feature and four images, daily activity, three observations, six albums, weekly rhythm and clock, audio profile and breadth, decades and tags, independent annual calendar, then rotation and source/counting panels. Removed duplicated legacy profile, charts and ranking sections from the New UI.

At 1280px, both pages measured the same component widths and heights: feature 1197x338, daily chart 1197x262, observations 1197x130, albums 1197x295, graphics rows 1197x333 and 1197x566, calendar 1197x311, bottom panels 1197x383. Internal spacing matched. The shared app shell places content 3px earlier than the reference. The prototype-only snapshot footer is not application UI. Actual listening values differ from the frozen prototype because the app uses the current UTC date.

Only extra UI retained is a compact exact-data disclosure inside the source/counting explanation. It exposes daily and hourly numbers accessibly without changing the graphic panels. Album and rotation links use B's local artist search behaviour.

7/30/90-day selections use exactly that many UTC calendar dates, including today, consistently across summary, activity, rhythm and audio data. The independent calendar has 364 cells and remains unchanged across selections. Tests cover other-listener and future-event exclusion, empty metadata and 90-day boundaries.

Validation: full Windows suite 522/522 passed (`tests-report-b.log` outside checkout). Final template compile and Report tests 4/4 passed after the anchor refinement. Browser checked desktop comparison, all three periods, exact-data disclosure, and album navigation into Tracks. No browser console errors. Responsive CSS is retained from B, but the viewport capability did not apply the requested narrow size, so mobile browser verification is incomplete. Do not claim it passed.

Local preview http://127.0.0.1:17685/report, isolated copied data and blocked outbound integrations. Current server PID 118260; verify command before stopping. No commit, push, release, deployment or production change.
