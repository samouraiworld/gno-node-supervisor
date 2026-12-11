# Snapshot restore (milestone 4)

A restore replaces a stuck node's database with a recent snapshot, then lets the node sync the blocks since. It is the second rung of heal's ladder ([`heal.md`](heal.md)): a restart first, then a restore, then a stop. It only ever touches the node's `db/` directory and its consensus WAL. `secrets/` (`priv_validator_key.json`, `priv_validator_state.json`, `node_key.json`), `config/`, tmkms files and the supervisor's own files are never moved, changed or removed.

Restores are **off** by default on every role:

| Role | Restore |
| --- | --- |
| validator | operator only: heal alerts `heal-restore-proposed`, the operator runs `gnosupervisor restore` |
| sentry | automatic with `--heal --snapshot-restore`, or by the operator |
| snapshotter | never automatic (it makes snapshots); the operator may still run `gnosupervisor restore` |

## Snapshot sources

`--snapshot-source` (default `https://snapshots.gno.land`) is an `https://` URL or an absolute directory. Plain `http://` is accepted only to a loopback address, for tests; an `https://` source may redirect to `https://` only. An empty value turns restores off. The source publishes what snapshots.gno.land publishes:

- `index.json`: `{"chain_id": "...", "snapshots": [{"file": "snapshots/<chain>_<height>_<YYYYMMDDTHHMMSSZ>.tar.zst", "height": N, "time": "...", "size": BYTES, "sha256": "<hex>"}]}`;
- beside each snapshot, `<file>.sha256` in `sha256sum`'s format;
- each snapshot is a zstd-compressed tar of the node's `db/` directory.

The supervisor takes the highest snapshot the index lists for the node's chain. **A sha256 is mandatory: no checksum, no restore.** The index's checksum and the `.sha256` file must both be there and agree, and the download must match them and the announced size. This proves integrity only, not origin: both come from the same server. A forged snapshot can do harm, which is why the height and continuity checks below exist and why a validator is never restored automatically. Samourai's own snapshotter is not a source until it publishes a sha256 manifest.

## When it runs

**Automatically** (sentry, `--heal --snapshot-restore`), all of these must hold:

- the node is `behind-stuck`: idle, not catching up, most connected trusted peers two or more blocks ahead;
- heal already restarted it for `behind-stuck` at this same height, and it is still stuck `--restore-after` (20 min) later: `behind-stuck` again, or `sync-stuck` with most trusted peers two or more blocks ahead (a node restarted behind its peers enters block sync; Lours, 2026-12-11). No further restart is made meanwhile;
- the halt guard allows it: no halt pending or voted ahead, no switch in progress or just made, halt params readable. A `network-stall` is never restored;
- the restore budget allows it: `--max-restores-per-day` (1) in any 24 hours, kept in the state file. A restore due beyond it stops heal (`heal-exhausted`).

A restore refused before its download (no snapshot, too little space, a snapshot above the trusted peers) spends no budget; it is tried again at the same height only `--restore-after` later.

**On a validator**, heal stops at `heal-restore-proposed` (the snapshot, its height, the trusted peers' height) and never restarts it again for that condition. The operator decides, on the host:

```
gnosupervisor restore --data-dir <dir> [--force-network-stall]
```

The command needs the supervisor running: it writes a request file (`gnosupervisor.restore`) in the data directory, the supervisor picks it up at its next poll and runs the same steps and checks, and the command follows the state file until the restore ends (exit 0 only when it is done). The supervisor refuses the request when the halt guard holds, when the node commits blocks, when no trusted peer reports its height for 10 minutes (the request waits for one until then), or in a `network-stall` unless `--force-network-stall` is given: a node restored during a stall waits like the others, and a validator's signer then refuses the round it lost. A request older than 30 minutes when the supervisor reads it is refused: run the command again. The supervisor claims the request file with one rename before it acts on it, and the command withdraws it the same way when it leaves without a result (interrupted, or past `--wait`): only one side gets it, and the command says which. A request waiting for a trusted peer is not claimed yet, so it can still be withdrawn. The command reports only an operator restore's result, never an automatic one's. An operator's restore is not counted against the budget.

## Steps

The state file records `restoring {step, snapshot, ...}` before each step, so a supervisor that stops mid-restore resumes from it.

1. **download** (the node runs): free space is checked on the volume of the data directory and of `db/`: the archive, plus the larger of the current `db/` and `--snapshot-expand-ratio` (3) times the archive (the unpacked size is not published), plus `--min-free-after-restore` (10 GiB) kept free. The snapshot is downloaded to `<data-dir>/gnosupervisor-snapshot/` and verified. A download that receives nothing for 2 minutes fails.
2. **extract**: unpacked into `<db>.new` beside `db/`, then the archive is removed. Only directories and regular files under `db/` are accepted (no link, device, absolute path or `..`). The unpacked size and the number of entries (1,000,000) are capped, and the extraction stops when the free space would drop below `--min-free-after-restore`. Files and directories are synced.
3. **check** (the node runs): the snapshot's committed height S and chain are read offline from `<db>.new`. S must be the height the index announced, must not be above the highest height a trusted peer has committed (its working height minus one), and the release for S is resolved and prepared (its startup gates checked) before the node is touched. The node is sampled once more: a block committed or a halt recorded during the download ends the restore.
4. **swap** (the node stopped, its exit confirmed): checked against the old db, read offline: S must not be below the last halt the node had crossed, nor `--max-restore-regression` (2000) blocks or more below its committed height; and the snapshot must hold its own block S and the block at min(old height, S), whose hash and validator set hash must match the old db's (continuity). An old db that cannot be read, or lacks that block, is logged and does not block the restore. Then `db/` and the WAL directory are renamed to `<dir>.bak-<UTC time>`, and `<db>.new` to `db/`; each rename is synced. That last rename is the commit point.
5. **confirm**: the node starts on the snapshot. Within `--restore-confirm-after` (20 min) of the swap it must report `catching_up=false` while at least one trusted peer reports its height and most trusted peers are not two or more blocks ahead of it, then commit one more block. The deadline runs from the swap: a supervisor restarted meanwhile does not extend it. The restore is then done, and backups beyond `--backups-keep` (1) are removed.

The continuity check runs once the node is stopped (the spec lists it before the stop): the old db can only be read consistently while gnoland does not write it. A failed check still leaves the node's data untouched.

**Refusals** before the swap (a bad checksum, too little space, a check that fails) remove `<db>.new` and the download and leave the node as it was; heal goes on with its ladder.

**Rollback**: a restored node that does not catch up in time, or that exits before it does (whatever its exit code), is stopped; the restored `db/` and the WAL it wrote are removed, the backups are moved back (a node that had no WAL gets none), and heal stops (`heal-exhausted`) until `gnosupervisor resume`.

**Resume after a crash of the supervisor**: in `download`, `extract` or `check`, `<db>.new` and the download are removed and the old db starts. In `swap`, if `<db>.new` is still there the swap had not committed: `db/` and the WAL are moved back. Otherwise the swap had committed and the confirmation goes on. In `rollback`, the rollback is finished. A restore the supervisor cannot finish or roll back (a backup removed by hand, a full disk) makes every start fail: put `db/` and the WAL back by hand, then run `gnosupervisor resume --drop-restore` to forget it.

## Alerts and metrics

| Event | Meaning |
| --- | --- |
| `heal-restore-proposed` | validator: a restore would be next; the operator decides |
| `heal-restore-started` | a restore began (snapshot, height, trusted peers' height) |
| `heal-restore-verified` | the snapshot was downloaded and matches its sha256 |
| `heal-restore-swapped` | the snapshot replaced `db/`; the node starts on it |
| `heal-restore-done` | the restored node caught up |
| `heal-restore-refused` | a check refused the restore; the node's data is untouched |
| `heal-restore-failed` | the restore stopped before the swap (an error, an interruption); the node's data is untouched |
| `heal-restore-rolled-back` | the restored node did not catch up; the old db is back, heal stops |

| Metric | |
| --- | --- |
| `gnosupervisor_restore_step{step}` | the step in progress (`none` when no restore runs) |
| `gnosupervisor_restores_total{result}` | restores ended: `done`, `refused`, `failed`, `rolled-back` |
| `gnosupervisor_restore_budget_left` | automatic restores the day's budget still allows |

`gnosupervisor status` shows `restoring` while a restore runs and `last_restore` after. `gnosupervisor resume` also clears the restore budget.

## Limits

- The snapshot's origin is not authenticated: integrity only (sha256 from the same server). Signed manifests are required before validators could ever be restored automatically. An operator restore of a validator trusts the source as much as the operator does: the height and continuity checks limit, not prevent, a forged snapshot, and continuity cannot be checked when the old db is unreadable (often the reason for the restore).
- A `db/` or WAL directory that is a mount point cannot be renamed: the swap fails, is undone, and the node starts again on its own db (`heal-restore-failed`).
- The confirmation's first caught-up height is kept in memory: a supervisor restarted during the confirmation waits for one more block, within the same deadline.
- Only a `db/` directory under a separate path from `secrets/` and `config/` is restored: a data directory whose `db_dir` or `wal_file` would make the move take something else along (the data directory itself, an ancestor of `secrets/`) gets no restore, and `--snapshot-restore` refuses to start on it.
- A restore needs the trusted peers' heights: a node with no trusted peer connected, or with a hung RPC, is never restored.
- The free-space estimate is a ratio of the archive's size; the extraction's own floor check is the guard that holds.
- A trusted peer more than `--max-plausible-gap` blocks ahead is ignored as a lie: a node further behind than that is never seen as behind-stuck, so heal never restores it. Restart the supervisor with a larger `--max-plausible-gap` and run `gnosupervisor restore`, or restore by hand.
- A download fails when it receives nothing for 2 minutes, but has no overall deadline: a slow, steady server can make it last. The node keeps running meanwhile.
