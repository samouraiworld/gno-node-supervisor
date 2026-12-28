# ADR: A validator switches at a live halt only after its sentries

Status: accepted 2026-12-23.

## Context

At a GovDAO-voted halt, each supervised node switches on its own: `crossHalt` (`live.go`) records
`Switching` as soon as the release is ready, approved and the config checks pass. A validator and
its sentry therefore switch independently, seconds apart. A validator that runs the new release
before its sentry does cannot reach the network through it: liveness loss, not a safety issue
(tmkms refuses a conflicting signature from its own state; with gnokms the guard is gnoland's sign
state file, which the switch keeps; see gno-validator-tools #25).

The operator wants a voted halt to need nothing from them, with the sentry first: a validator
whose supervisor is started before its sentry's must wait for it.

The rolling-patch gate (`--patch-after`, `patchgate.go`) already reads other nodes' `/status`, but
it applies only with `--auto-patch`, and its "in sync" rule (`!catching_up`) does not hold at a halt:
a node with no peer stays `catching_up` (tm2 `blockchain/pool.go:192`, "Need at least 1 peer").
A sentry whose only peer is its stopped validator would block the validator forever.

## Decision

1. A validator lists the nodes it waits for with `--switch-after <url,...>` (`--role validator`
   only; independent of `--auto-patch` and `--patch-after`; decided 2026-12-23). Without it, nothing
   changes.
2. In `crossHalt`, once the release is ready and the switch checks pass (no downgrade, floor,
   config, signer), and before the approval is read again and `Switching` is written, the
   validator waits until every listed node answers `/status` with:
   - `node_info.network` equal to the chain ID;
   - `build_version` that meets the halt's floor;
   - `latest_block_height` at or above the halt height.

   `catching_up` is not required, for the reason above: at a halt, no block exists past the
   halt height, so a node that holds it and runs a release past the floor is ready.
3. The node stays stopped while it waits (same as `halt-not-ready`). Alerts:
   `switch-waiting-sentries` at the start and every `SwitchWaitAlert`, with each node's state.
4. A supervisor restarted during the wait goes through `crossHalt` again and waits again. Once
   `Switching` is recorded, the wait is over: a restart starts the new release. The wait start
   is kept in the state file (`Pending.WaitSince`), so `--switch-wait` is not stretched by
   restarts; a re-voted halt is a new `Pending` and waits a full `--switch-wait`.

   The operator's hold ends the wait at the next poll, a `/status` read in progress included, and
   the run loop holds the node as it does anywhere else (added 2026-12-28; before, a hold was
   confirmed only once the wait was over). The other waits of `crossHalt`, for the release and its
   approval, end the same way. The hold clears `WaitSince`, so the time on hold does not count and
   a full wait starts once it is lifted. A supervisor may not see a hold: set and lifted while none
   runs, lifted as one starts, or shorter than a poll. `gnosupervisor unhold` therefore records
   when it lifts one, as the modification time of `gnosupervisor.unhold`, and no wait counts from
   before it. It is a file, as the hold is: `unhold` works beside a supervisor, which alone
   writes the state file. The rest of the wait could have been kept
   instead; a full one needs no new field in the state file, and what the sentries did before a
   hold of any length says little after it. A hold set once `Switching` is recorded still stops
   the start, and the wait is not done again after it.
5. Timeout (decided 2026-12-23): after `--switch-wait` (default 10m) the validator starts the new
   release anyway and sends `switch-sentry-timeout`, naming the nodes not ready. The wait guards
   liveness only (tmkms guards against double signing), so a broken `/status` on a running
   sentry must not keep the validator down. `--switch-wait 0` waits with no limit. At most 16
   URLs, duplicates dropped. `/status` is not authenticated: a node that lies changes only when
   the validator switches, within `--switch-wait`.
6. Signer check (decided 2026-12-23; scope widened after review the same day). On
   a node whose config names an external signer (`tmkms_listener.listen_addr` or
   `remote_signer`), or that ran with one, whatever its `--role`:
   - the config names an external signer and a local key file exists (`LocalSignerPath()`, or
     gnoland's default `secrets/priv_validator_key.json`): refuse. A release that ignores the
     external signer setting would sign with that file and a stale sign state.
   - the state file records that this node ran with an external signer (`ExternalSigner`, set at
     every start whose config names one), and `config.toml` no longer names one: refuse, at any
     start.

   When: at a live switch, before the wait and again before `Switching` is written; and right
   before every start of gnoland. A start of a new release (another one than `LastStarted`, kept
   in the state file: a ledger halt, a rolling patch; or the first start after a recorded
   `Switching` or `Patch.Applying`) is refused on either rule. A restart of the same release is
   refused on the second rule only: its settings changed. On the first it starts, since that
   release ran with that key file, with an alert `signer-refusal-ahead`; an upgraded supervisor
   (no `LastStarted` yet) does not stop a running node.

   `LastStarted` names a release that started and ran (changed 2026-12-28; it was written right
   before the start, so a release that failed its first start was then taken for one that ran, and
   a key file back meanwhile raised the alert only). It ran once the node reports, or holds when
   it is stopped, two blocks past the height it was started at. A process that started, or an RPC
   that answers, is not enough: gnoland loads its signer settings before its first block, and that
   block may be the replay of one stored before the start (at a halt, the block past it is). The
   watchers record it while the node runs, if the RPC reports that release, so a supervisor killed
   later finds it. Without an RPC on TCP it is recorded once gnoland stops only. A release v0.4.0
   recorded before a failed start stays recorded: the file does not tell the difference. `ExternalSigner`
   is still written before the start, whatever it gives: recorded early, it refuses more. A state
   file with no `LastStarted` names, at its first start, the release before the switch or patch
   under way, or else the one it starts, so that the release after it is a new one.

   A refusal is a sticky stop,
   `switch-refused-key-file` or `switch-refused-signer`; `gnosupervisor resume` after the latter
   forgets `ExternalSigner`; a refused start does not change `LastStarted`, so a resume without a
   fix is refused again. The check reads the files gnoland reads a moment later: it narrows the
   window in which a key file comes back, it does not close it. A rolling patch the check refuses
   is not applied (`patch-signer-refused`): the running release is not stopped for it.

   In `--prepare-only` mode the operator decides at a halt, so no switch and no other start is
   checked, except the first start of a rolling patch (decided 2026-12-24): `--auto-patch` applies it with no
   operator in that mode too.

   Residual: a state file written before this release has no `ExternalSigner`; a supervisor
   upgraded in the same window as a config that loses its external signer is not refused. The
   role's admission check covers the playbook path.
7. Stale signer socket (decided 2026-12-23): before each start, when `tmkms_listener.listen_addr`
   is `unix://<path>`, the supervisor removes `<path>` only if it is a unix socket and a connect
   to it is refused (no listener), and it belongs to the supervisor's user (gnoland runs as that
   user). One log line per removal; a socket with a listener is left in place (the start then
   fails, as without the supervisor). gnoland does not do it
   (`privval/config.go:198`), so after a SIGKILL the next start fails with EADDRINUSE.
8. The gate reads `/status` with its own code (`switchgate.go`) and reuses only `getJSON`, so the
   rolling-patch files stay unchanged.

## Role variable

A follow-up PR in gno-validator-tools adds the role variable that passes `--switch-after` and
`--switch-wait`, with the image digest of the first supervisor release that has them (decided
2026-12-23). Until then the role's pinned image (v0.3.0) does not know the flags.
