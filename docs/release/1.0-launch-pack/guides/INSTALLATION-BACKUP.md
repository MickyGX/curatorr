# Full installation backup and restore

Available to the actual server administrator. Account-preview and co-admin sessions cannot download or restore installation backups.

In 0.1, open **Settings → General → Backup & restore**. In the 1.0 interface, open **Settings → Server → Backup & restore**.

Choose **Create full backup**, wait for verification, then **Download**. Keep a copy outside the Curatorr data folder. The archive contains the configuration and service tokens, accounts and password hashes, consistent SQLite snapshots, library/listening/playlist/analysis records and local artwork. It is compressed, not encrypted. Store it privately and never attach it to a public issue.

Media-server music files, container images, Docker environment variables, external files reached through symlinks and browser player queues/preferences are not included. Keep your Compose configuration and the matching image reference separately. Existing playlist exports remain available for portable playlist-only transfers.

To restore, select a full `.curatorr-backup.gz` file and choose **Inspect backup**. Curatorr checks the format, size limits, filenames, file checksums, source, application version, database schema and integrity, then rehearses migrations on a disposable database. Inspection does not replace your current data. Uploaded files are never extracted to live data directories.

Review the summary, type **RESTORE**, then choose **Restore and restart** (or **Stage restore** when running directly with Node). A verified backup of the current installation is retained before any replacement. Restoration applies before the application opens its database on restart. Interrupted replacement is rolled back using a local journal. After success, earlier login sessions are invalidated; sign in with an account from the restored backup. You can inspect and restore the retained **Before restore** backup to undo the operation.

Docker installations must have a restart policy such as `unless-stopped`. Curatorr exits after staging so the container restarts and applies the restoration. When running directly with Node, the page tells you to restart Curatorr manually. A data restore never changes provider playlists/ratings back on Plex, Jellyfin, Emby or Navidrome, and it does not install another application version.

Configured installations must retain their music source. A fresh unconfigured installation can restore the source saved in its backup. Backups from newer versions or unsupported database schemas are rejected; use the matching/newer application image rather than attempting a downgrade against a migrated database.

Current limits: 512 MB uploaded compressed archive, 4 GB expanded data and 10,000 files. Finish running jobs before backing up or restoring. Backups and pre-restore recovery data are retained in `DATA_DIR/.installation-backups` and private restore-history folders inside the managed appdata roots. They are excluded from subsequent exports to prevent recursion. Expired temporary upload inspections are cleared after 30 minutes when another backup is inspected. Saved backups and recovery copies are never removed automatically; monitor free space and keep downloaded copies off the instance.

Use separate, non-overlapping configuration, data and local-artwork directories. The main database must be inside `DATA_DIR`. Writable directory mounts, as in the supplied Docker Compose example, are required for in-app restoration; a single bind-mounted/read-only configuration file cannot be replaced this way.

The stable and 1.0 implementations share the same archive format. The 1.0 validator also recognises its player/acquisition runtime tables. A 0.1 backup can be restored by a compatible 1.0 build; a 1.0 backup must not be used to downgrade a 0.1 database.
