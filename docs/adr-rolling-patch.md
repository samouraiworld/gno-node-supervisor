# ADR: Rolling patches applied by the supervisor

Status: accepted 2026-12-22.

## Context

A rolling patch is a release with no halt: `kind: rolling` in the chain's `upgrades.json`, no halt
height, no floor, no proposal, same MAJOR.MINOR as the release before it (`v1.8.0` then `v1.8.1`).
Nodes on the old release and on the patch serve the same blocks, so nodes switch one by one.

Today the supervisor applies a rolling patch only at start, and only if the operator's copy of the
ledger (`--ledger`) already lists it: it never fetches the ledger. Someone has to update the file on
every node and restart the supervisor. The team does not run Ansible, so that step is missed.

gno's `RELEASING.md` already plans for a supervisor that does this itself: on mainnet, a rolling
release's ledger entry is added on the agreed switch day, "before the nodes switch, ... so a
supervisor installs it in its next daily window". A withdrawn rolling release has its entry
removed again; "supervisors that installed it keep it until their operator acts". On a testnet
(Onyx), the entry is added only once the testnet's nodes run the candidate, so there it lags.

## Decision

Off by default: `--auto-patch`. The fetch, the gate and the restart below apply only with it.
Two parts apply to every node: a stored ledger (below) is used at every start, with or without
`--auto-patch`; and a node past a live switch the state file records runs the last rolling patch
its ledger lists for that range, when it is above the switch's release.

### 1. Source: the ledger on `chain/mainnet`, checked against the registry

- The supervisor fetches the chain's ledger over HTTPS, by default
  `https://raw.githubusercontent.com/gnolang/gno/chain/mainnet/misc/deployments/<folder>/upgrades.json`
  (`<folder>` from the chain id: `mainnet.gno.land` for `gnoland-1`, `onyx.gno.land` for
  `onyx-1`; another chain needs `--patch-ledger-url`). `chain/mainnet` is never rebased and holds
  both ledgers. Every `--patch-check-interval` (1 h, with jitter), 30 s timeout, at most 1 MiB.
  A redirect stays on the scheme, host and port the fetch started from. The URL may carry no
  credentials; a query is shown as `xxxxx` wherever the URL is reported.
- Registry tags are not a signal: gno publishes a release before its switch day (a pre-release on
  GitHub), so a new tag does not mean "switch now". The registry is used only as a check: the
  entry's tag must resolve to the entry's digest.
- A fetched ledger is accepted only if all of these hold; otherwise it is ignored, the node keeps
  running, and `patch-source-refused` names the reason:
  - it parses and passes gno's own `upgrades.Validate`;
  - same `chain_id` and `genesis_sha256` as `--ledger` (and so as the genesis file);
  - it extends the ledger the node runs on (`--ledger`, or the ledger stored at the last patch):
    every entry of it is in the fetched one, in the same place, compared field by field. A fact
    still null may be filled in later, even on a complete entry (a halt time, a proposal, a
    digest); a non-null value never changes nor becomes null. Only the last entry may still be
    pending (changed or dropped); new entries may follow it;
  - every coordinated upgrade it adds after `--ledger` agrees with the switch the state file
    records (height, version, digest). A disagreement is refused, never a stop: a remote file
    must not be able to stop a node.
- Unreachable: nothing changes; `patch-source-unreachable` after 24 h without one good fetch.
- The accepted ledger is kept in the data directory (`gnosupervisor.ledger.json`, mode 0600,
  written atomically) and used at start in place of `--ledger` when it extends it. An operator
  who updates `--ledger` past it wins, as today. At start the pending last entry is the
  operator's: a stored ledger that does not keep it is set aside (`patch-source-refused` reason
  `stored`) and `--ledger` is used, so a halt the operator pinned ahead of its build is never
  lost. A fetched ledger may still drop the pending last entry of the ledger the node runs on.
- A rolling entry removed upstream before this node applied it cancels it (`patch-withdrawn`).
  Removed after: the node keeps it, alerts `patch-withdrawn`, and refuses further fetches that
  lack it until the operator acts (`gnosupervisor resume --patch`), as `RELEASING.md` says.

### 2. Trust: what must hold before a patch runs

The candidate is the last complete rolling entry of the range the node runs now.

- Same range as the running release, strictly above the running version (no downgrade, no
  sideways move), not a pre-release on `gnoland-1`.
- The image tag resolves, in the registry, to the entry's digest.
- The digest carries a signature of gnolang's release workflow for that tag: the release policy
  the live halt uses (`--release-policy`). A ledger-pinned release does not need one today; a
  fetched one does.
- Pulled by digest, then `gnoland version` in the sandbox must report the entry's version
  (`Store.Prepare`, as for a live halt).
- `--approved-releases`, when set, applies too: an unlisted patch is never pulled.
- Human gate, recommended: a veto delay. The patch is announced (`patch-available`, with
  `version@digest`, the time it will apply and the command to stop it) and applied no earlier than
  `--patch-delay` later (default 24 h). Until then `gnosupervisor patch-veto` stops it on that
  node. Risk: if nobody reads the alert, the delay only postpones; the veto is per node.
  Upstream withdrawing the entry within the delay cancels it on every node.
  - Rejected, no gate (the live halt's trust today): one compromised release path or ledger commit
    reaches every supervised node within an hour, before any human sees it.
  - Rejected as the default, `--approved-releases` alone: manual on every node, which this work
    exists to avoid. It stays available. A node left without the approval stays on its old patch,
    which still works (no halt), so the risk is only a node left behind.

### 3. When

The patch is prepared (resolved, verified, pulled, checked) as soon as it is announced, so the
restart costs only a stop and a start (about 3.5 min on Onyx). It is applied at the first moment
all of these hold:

- the delay has passed, and the clock is inside `--patch-window` (UTC, daily; default
  `07:00-11:00`, team hours, so someone is there if it goes wrong);
- no halt is pending or scheduled (no `Pending`, no `Switching`, no chain halt param `halt_height`
  above the node's height - 2: gno leaves it set, and a halt the node has crossed is past) and no
  switch happened in the last 24 h. A patch overtaken by a halt is dropped: the next range
  has its own release;
- no hold, no stop the operator lifts, no restore in progress, heal budget not exhausted, no heal
  restart in the last hour;
- the node is in sync: `catching_up` false, not behind its trusted peers (heal's measure), last
  block younger than `--stuck-after`;
- no veto file;
- a node in the validator set (voting power above 0) runs with `--role validator`: one run with
  another role would restart with no wait for its sentries;
- validators only: every node in `--patch-after` (the operator's own sentries, RPC URLs) reports
  the patch version in `/status` and is in sync (not catching up, last block younger than
  `--stuck-after`, at most a minute ahead of the validator's clock), for at least `--patch-soak`
  (2 h). A validator with `--auto-patch` needs trusted peers, as for heal, and its patch waits
  until one of them works at its height or ahead: without that it cannot tell it is behind the network.

While a patch is ready the gate is checked every minute (the fetch stays at the interval). Each
blocked attempt is logged; the delay and the window are only logged (`patch-available` gave the
time), any other reason sends `patch-deferred` once per reason, then every 6 h. At most one patch
restart per day per node. Once the node is stopped for the patch, the candidate, the ledger, the
veto and the hold are checked again; a refusal there starts the same release again, and the
patch is not sent again before the next accepted fetch.

Sentry first without a controller: sentries have no `--patch-after`, so they patch first, in the
window after the delay; a validator lists its sentries in `--patch-after` and follows them after
the soak, at the next window. A sentry that is down or refuses the patch blocks its validator,
which sends `patch-waiting` (the safe side: the validator keeps its working release).

What a validator misses: the blocks of one restart (a few minutes of signatures), as for any
restart. `validator-down` is held back during a planned patch restart: it is not raised for the
first `--downtime-alert-after` + 10 minutes; `patch-applying` is sent.

After the restart: `patch-applied` once the node reports the new version and commits 2 blocks.
For 1 h after the restart, whether `patch-applied` was sent or not, the patch is on trial: every
exit counts toward its rollback, with or without blocks committed since the last start, and a
panic (exit code 2) counts as a crash unless the chain's halt params put a halt at the height the
node stopped at (then it is a halt the ledger does not record, as for any release). If the patch
keeps exiting within that hour (`--max-restarts`, or heal's restart budget), or cannot be
prepared again right after its restart, the supervisor starts the previous release again
(allowed: same range, it serves the same blocks), records the patch as refused for this node and
sends `patch-failed`. The previous release is the one the node ran before the patch: a patch of
the range released in between was never the candidate (no delay, no veto, no approval), so it is
refused too. It does not retry that patch until `gnosupervisor resume --patch`. A patch that
hangs instead of exiting is left to heal, and no rollback happens. A newer patch of the range
is not announced during the trial: it would replace the record the rollback reads. After the
hour the patch is an ordinary release: a crash loop is an ordinary one, and a panic after
committing blocks is a halt the ledger does not record. A restart not confirmed within the hour
is no longer a planned restart: `validator-down` as usual.

### 4. Operator view

- Alerts (log and webhook): `patch-available`, `patch-ready`, `patch-deferred`, `patch-waiting`,
  `patch-applying`, `patch-applied`, `patch-refused` (reason `digest`, `not-approved`, `prepare`
  for the pull, signature and version check, `downgrade`, `version`, `store`), `patch-vetoed`,
  `patch-withdrawn`, `patch-failed`, `patch-source-unreachable`, `patch-source-refused`.
- Metrics: `gnosupervisor_patch_candidate_info{version}`, `gnosupervisor_patch_apply_after_seconds`,
  `gnosupervisor_patch_state{state="none|waiting|deferred|applying|failed|vetoed"}`,
  `gnosupervisor_patch_source_last_ok_seconds`.
- `gnosupervisor status`: a `patch` block with the source URL, last fetch and its result, the
  candidate `version@digest`, its state, when it was seen (`seen_at`; it may apply
  `--patch-delay` later, which the metric gives), and any veto.
- `gnosupervisor patch-veto --data-dir <dir> [--version vX.Y.Z] [--reason <text>]` (no version:
  pause every patch) and `patch-veto --cancel` take no lock (like `hold`), so they work beside a
  running supervisor. `gnosupervisor resume --patch` clears a failed or withdrawn patch and
  deletes the stored ledger; it takes the data directory lock, so the supervisor is stopped first.
- The team sees all of it in the webhook channel and Grafana. Nothing needs Ansible.

### 5. Role impact (later row, listed only)

The gnosupervisor role will need: `--auto-patch`, `--patch-ledger-url` (only off the two known
chains), `--patch-check-interval`, `--patch-window`, `--patch-delay`, `--patch-after` (validators:
their sentries' RPC URLs), `--patch-soak`; and outbound HTTPS to `raw.githubusercontent.com`.

## Consequences

- Trust changes from "the ledger in hand" to "the ledger on gnolang/gno `chain/mainnet`, for
  rolling patches only, each also signed by gnolang's release workflow". Both rest on gnolang's
  GitHub; the delay and the veto are the human check.
- A new node still joins with `--ledger`; the fetched ledger also gives it patches recorded after.
- The state file gains a `patch` record (candidate, announced at, refused versions); the veto is a
  file next to `gnosupervisor.hold`.
