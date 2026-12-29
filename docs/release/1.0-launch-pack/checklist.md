# Curatorr 1.0 preview rollout checklist

Local preparation status, 23 December 2026. PR #219 remains unmerged. No new publication or deployment is authorised by this checklist.

## Completed

- [x] Stable 0.1.123 released with in-app backup and restore.
- [x] Dedicated 1.0 preview image published for amd64 and arm64; updated image `cf4bcd140260` recorded by immutable tag and digest.
- [x] Registry-pulled fresh installation, copied-data upgrade and matching old-image/data rollback passed on local amd64 Docker.
- [x] Browser backup upload, inspection, restore and automatic Docker restart tested on the isolated QNAP preview.
- [x] Z Fold checks completed: locked/background playback, media controls, interruption and reconnect/resume.
- [x] Extended local audio soak completed; resume-position fix and follow-up checks recorded in the repository checklist.
- [x] Nine screenshots selected and reviewed with a demonstration name/avatar, including Listening Room.
- [x] Public preview wiki updated with screenshots, supported features and migration guidance.
- [x] Walkthrough reviewed and accepted; 28-second rock promo reviewed and accepted.
- [x] Local launch pack assembled with media, channel drafts, placement copy and feedback templates.
- [x] Historical "release first" wording refreshed; dated test/publication evidence retained.

## Next: preview feedback round

- [ ] Review this launch pack and choose the public channels and final wording.
- [x] Documentation/media commit, push and CI check authorised. The latest exact-head result is recorded in PR #219.
- [ ] Separately authorise public media placement and README/wiki updates; verify hosted video links.
- [ ] Separately authorise channel posts. Use follow-up wording because the preview is already published.
- [ ] Gather feedback using version, source/account role, device/browser and reproducible steps.
- [ ] Prioritise data loss or access-boundary problems, playback regressions, migration/restore problems, then usability defects.
- [ ] Reproduce fixes with isolated data and relevant tests before proposing a preview update.

## Before a stable 1.0 decision

- [ ] Physical iOS testing and prolonged mobile gapless/crossfade validation.
- [ ] End-to-end Plex timeline, webhook and import reconciliation before enabling playback reporting.
- [ ] Unsupported-format/transcoding validation and clear fallback behaviour.
- [ ] Provider-specific live integration checks; do not imply that every provider has newly passed certification.
- [ ] Authorised real slskd peer transfer and provider-scan integration before presenting direct acquisition as finished.
- [ ] Physical arm64 runtime test, if support claims extend beyond the successful multi-architecture build.
- [ ] Review preview feedback and repeat affected upgrade/rollback checks for later schema changes.
- [ ] Review PR #219, current CI, final capability notes and the stable cutover plan before any merge/release approval.

Offline/native playback, non-Plex browser playback and preview-data merge-back remain separate work. Classic switches presentation only; it is not binary rollback. Keep stable 0.1 available and defer its archive decision until the 1.0 support path is established.

See the repository evidence in [reference](guides/1.0-REVIEW-CHECKLIST.md). This preparation does not claim new runtime tests or a new exact-head CI result.
