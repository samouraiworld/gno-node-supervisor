# ADR: A validator switches at a live halt only after its sentries

Status: accepted 2026-12-23.

## Context

At a GovDAO-voted halt, each supervised node switches on its own: `crossHalt` (`live.go`) records
`Switching` as soon as the release is ready, approved and the config checks pass. A validator and
its sentry therefore switch independently, seconds apart. A validator that runs the new release
before its sentry does cannot reach the network through it: liveness loss, not a safety issue
(the external signer, tmkms, refuses a conflicting signature; see gno-validator-tools #25).

The operator wants a voted halt to need nothing from them, with the sentry first: a validator
whose supervisor is started before its sentry's must wait for it.

The rolling-patch gate (`--patch-after`, `patchgate.go`) already reads other nodes' `/status`, but
it applies only with `--auto-patch`, and its "in sync" rule (`!catching_up`) does not hold at a halt:
a node with no peer stays `catching_up` (tm2 `blockchain/pool.go:192`, "Need at least 1 peer").
A sentry whose only peer is its stopped validator would block the validator forever.

## Decision (proposed)

1. A validator lists the nodes it waits for with `--switch-after <url,...>` (`--role validator`
   only; independent of `--auto-patch` and `--patch-after`; Lours 2026-12-23). Without it, nothing
   changes.
2. In `crossHalt`, after the floor and config checks and before `Switching` is written, the
   validator waits until every listed node answers `/status` with:
   - `node_info.network` equal to the chain ID;
   - `build_version` that meets the halt's floor;
   - `latest_block_height` at or above the halt height.

   `catching_up` is not required, for the reason above: at a halt, no block exists past the
   halt height, so a node that holds it and runs a release past the floor is ready.
3. The node stays stopped while it waits (same as `halt-not-ready`). Alerts:
   `switch-waiting-sentries` at the start and every `SwitchWaitAlert`, with each node's state.
4. A supervisor restarted during the wait goes through `crossHalt` again and waits again. Once
   `Switching` is recorded, the wait is over: a restart starts the new release.
5. Timeout (Lours 2026-12-23): after `--switch-wait` (default 10m) the validator starts the new
   release anyway and sends `switch-sentry-timeout`, naming the nodes not ready. The wait guards
   liveness only (tmkms guards against double signing), so a broken `/status` on a running
   sentry must not keep the validator down. `--switch-wait 0` waits with no limit. The deadline
   counts from the first wait in this process; a restart waits a full `--switch-wait` again.
6. Key check (Lours 2026-12-23), on a validator that switches automatically (not
   `--prepare-only`), next to `CheckConfig`, before `Switching` is written:
   - `config.toml` sets an external signer (`tmkms_listener.listen_addr` or `remote_signer`) and
     the local key file (`LocalSignerPath()`) exists: refuse. A release that ignores the external
     signer setting would sign with that file and a stale sign state.
   - the state file records that this node ran with an external signer, and `config.toml` no
     longer sets one: refuse.
   A refusal is a sticky stop (`StopSwitchRefused`) with the alert `switch-refused-key-file` or
   `switch-refused-signer`. Each start records `ExternalSigner` in the state file. In
   `--prepare-only` mode the operator's `switch` is unchanged.
7. Stale signer socket (Lours 2026-12-23): before each start, when `tmkms_listener.listen_addr`
   is `unix://<path>`, the supervisor removes `<path>` only if it is a unix socket and a connect
   to it is refused (no listener). One log line per removal. gnoland does not do it
   (`privval/config.go:198`), so after a SIGKILL the next start fails with EADDRINUSE.
8. The gate reads `/status` with its own code (`switchgate.go`) and reuses only `getJSON`, so the
   rolling-patch files stay unchanged.

## Role variable

A follow-up PR in gno-validator-tools adds the role variable that passes `--switch-after` and
`--switch-wait`, with the image digest of the first supervisor release that has them (Lours
2026-12-23). Until then the role's pinned image (v0.3.0) does not know the flags.
