# Contributing to Curatorr

Thanks for helping out. Bug reports, ideas, documentation fixes and code are all welcome. This page explains how to report problems, set up a development copy and send a pull request.

## Ways to help

- **Report a bug.** Open a [GitHub issue](https://github.com/MickyGX/curatorr/issues).
- **Suggest a feature or ask a question.** Start a [GitHub Discussion](https://github.com/MickyGX/curatorr/discussions) or ask on [Discord](https://discord.gg/TvrxJWD4PK).
- **Improve the docs.** The wiki lives in [`docs/wiki`](docs/wiki) and is published to the [GitHub Wiki](https://github.com/MickyGX/curatorr/wiki). Fixes there go through pull requests like code.
- **Fix a bug or build a feature.** See below.

## Reporting a bug

A good report gets fixed much faster. Please include:

- Your Curatorr version (shown at the top right of every page).
- Your media server and its version: Plex, Jellyfin or Emby.
- How you run Curatorr: Docker, Docker Compose, Unraid, the Windows desktop app, or something else.
- What you did, what you expected, and what happened instead.
- Relevant log lines. Admins can find the system log under **Settings → Logs**, and each job's runs under **Settings → Jobs**. Remove tokens, API keys and email addresses before posting.
- For playlist or matching problems, a few example tracks: artist, title, album, and the file path if it matters.

Library size helps too. Some problems only appear with very large libraries or many playlists.

## Security issues

Please don't report security problems in a public issue. Use **Report a vulnerability** on the repository's [Security tab](https://github.com/MickyGX/curatorr/security) so the details stay private until a fix is released. See the [security policy](SECURITY.md) for what to include.

## Before you start on code

For anything bigger than a small fix, open an issue or discussion first and describe what you plan to do. This avoids two people building the same thing, or a pull request that doesn't fit where Curatorr is going.

Small fixes, typo corrections and documentation improvements can go straight to a pull request.

## Development setup

### Requirements

- **Node.js 24.** CI and the Docker image both use Node 24. `better-sqlite3` is a native module, so a different major version may fail to install or crash at start-up.
- A Plex, Jellyfin or Emby server with a music library to test against.
- **Optional:** Lidarr, Tautulli, Last.fm or ListenBrainz accounts, and Music Assistant, for the features that use them.
- **Optional:** Python 3, only if you work on track analysis (`scripts/analyze-track-features.py` and the analyzer sidecar in `docker/analyzer`).

### Run from source

```bash
git clone https://github.com/MickyGX/curatorr.git
cd curatorr
npm ci
npm start
```

Open <http://localhost:7676> and the setup wizard will guide you through connecting your media server.

By default Curatorr keeps its settings in `config/config.json` and its database and other data in `data/`. Git ignores both, so your server URLs and tokens stay out of commits. These environment variables are useful during development:

| Variable | Default | Purpose |
|---|---|---|
| `PORT` | `7676` | Port to listen on |
| `CONFIG_PATH` | `config/config.json` | Settings file |
| `DATA_DIR` | `data` | Database, logs and artwork |
| `SESSION_SECRET` | random at each start | Set it to stay signed in across restarts |

See [Configuration](docs/wiki/Configuration.md) for the full list.

### Run in Docker

```bash
docker build -t curatorr:dev .
docker run --rm -p 7676:7676 -v "$PWD/dev-config:/app/config" -v "$PWD/dev-data:/app/data" curatorr:dev
```

Use a separate config and data folder from any Curatorr install you rely on. Some jobs write to your media server and to Lidarr, for example syncing playlists or requesting albums. Test against a server you don't mind changing, or turn those jobs off in **Settings → Jobs**.

## Project layout

Curatorr is a Node.js app using Express, server-rendered EJS pages and plain browser JavaScript. It has no front-end framework and no build step.

| Path | What's there |
|---|---|
| `src/index.js` | App start-up, sessions, security headers and route registration |
| `src/db.js` | SQLite schema, migrations and queries (`better-sqlite3`) |
| `src/routes/` | Pages (`pages.js`), JSON APIs (`api-*.js`), settings, wizard, auth and webhooks |
| `src/services/` | Media server clients, Lidarr, Last.fm, ListenBrainz, Spotify, TIDAL, YouTube, playlist building, imports and background jobs |
| `src/views/` | EJS page templates and shared partials |
| `public/` | Browser scripts, stylesheets and icons, served as they are |
| `src/test/` | Tests |
| `docs/wiki/` | User documentation |
| `scripts/`, `docker/analyzer/` | Track analysis tools and the analyzer sidecar |

A tip: `src/db.js` contains a NUL byte, so `grep` treats it as a binary file and silently prints nothing. Use `grep -a`, or your editor's search.

## Tests

```bash
npm test
```

Tests use Node's built-in test runner (`node:test`) and `supertest` for HTTP routes. They create their own temporary databases and never contact a real media server.

- Add or update tests for any change in behaviour. Bug fixes should include a test that fails without the fix.
- Put tests in `src/test/<area>.test.js`. To test a route, mount it on a small Express app with a test database; existing tests such as `missing-tracks.test.js` show how.
- Mock calls to external services (Plex, Jellyfin, Lidarr, Last.fm and so on). Tests must pass without network access.

CI runs `npm test` on Node 24 for every pull request to `main`.

## Coding guidelines

- **Match the code around you.** The code uses ES modules, two-space indentation, single quotes and semicolons.
- **Keep dependencies to a minimum.** Curatorr has five runtime dependencies. Discuss adding a new one in the issue first.
- **Browser code is plain JavaScript.** Scripts in `public/` run directly in the browser without bundling. Escape anything from the server or a media server before putting it into HTML.
- **Reuse the existing styles.** Use the existing classes in `public/styles-*.css` for tables, panels, buttons and badges so new pages match the rest of the app. Check both the dark and day themes.
- **Assume large libraries.** Some users have 150,000+ tracks and hundreds of playlists:
  - Page through media server results rather than fetching everything at once.
  - Split long lists of SQL parameters into batches with `chunkSqlParams()` in `db.js`, as SQLite limits how many one query can take.
  - Avoid work on every page load that grows with library size.
- **Support all three media servers where you can.** If a feature is Plex only, hide it on Jellyfin and Emby rather than showing something broken.
- **Database changes must migrate.** Existing installs upgrade in place, so new tables and columns need to be created automatically at start-up without losing data.
- **Write comments that explain why.** Explain why code does something unusual, not what each line does.

## Documentation

If your change affects what users see or do, update the matching page in `docs/wiki` in the same pull request. Keep it short and practical:

- Write for someone using Curatorr, not someone reading the code.
- Name screens, settings and buttons exactly as they appear in the app, in **bold**.
- Say what a setting does and when to change it.

## Pull requests

1. Fork the repository and create a branch from `main`, for example `fix/m3u-matching` or `feat/missing-page`.
2. Keep each pull request to one fix or feature. Smaller pull requests get reviewed sooner.
3. Make sure `npm test` passes.
4. In the description, explain:
   - what the change does and why
   - how you tested it, including which media server you used
   - any linked issue (`Fixes #123`)
5. For visible changes, add before and after screenshots.
6. Don't bump the version in `package.json` or edit the release notes in `docs/release/`. The maintainer does that when cutting a release.

Expect some back and forth during review. Releases go out as Docker images on Docker Hub (`mickygx/curatorr`), and each release's notes credit the people who reported or fixed what's in it.

## License

Curatorr is licensed under the [GNU Affero General Public License v3.0](LICENSE). By contributing, you agree that your contributions are licensed under the same terms.
