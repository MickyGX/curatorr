# Security Policy

## Supported versions

Security fixes go into the latest release only. Before reporting, please check that the problem still happens on the latest version of the Docker image (`mickygx/curatorr:latest`) or the Windows desktop app.

## Reporting a vulnerability

Please don't report security problems in a public issue, discussion or Discord channel.

Report them privately through GitHub instead:

1. Open the [Security tab](https://github.com/MickyGX/curatorr/security) of this repository.
2. Choose **Report a vulnerability**.
3. Describe the problem and how to reproduce it.

Only you and the maintainer can see the report.

Please include:

- your Curatorr version and how you run it (Docker, Unraid, Windows desktop app, and so on)
- what an attacker could do, and what access they need, for example anyone who can reach Curatorr, any signed-in user, or an admin
- steps to reproduce, or a proof of concept
- any logs or requests that show the problem, with your own tokens and API keys removed

## What happens next

Curatorr is maintained by one person, so a reply may take a few days. Once the problem is confirmed, a fix is prepared privately and released as soon as it's ready. The release notes describe the issue so users know to upgrade, and credit you unless you'd rather stay anonymous.

Please give the fix time to be released before sharing details publicly.

## Scope

Examples of what to report:

- getting into Curatorr without signing in, or getting admin access as an ordinary user
- seeing or changing another user's data
- leaking media server, Lidarr or other service tokens
- running code on the server, or injecting scripts into Curatorr's pages

Problems in Plex, Jellyfin, Emby, Lidarr or other services should go to those projects, unless Curatorr makes them worse.
