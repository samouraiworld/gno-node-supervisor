<p align="center">
  <img src="docs/assets/logo-gno-node-supervisor-512.png" alt="gno-node-supervisor logo" width="256">
</p>

# gno-node-supervisor

`gnosupervisor` runs a gnoland node across the coordinated upgrades recorded in a chain's upgrade ledger (gno's [`misc/deployments/<chain>/upgrades.json`](https://github.com/gnolang/gno/tree/master/misc/deployments)). It starts `gnoland start` on the release that runs the node's next block. When that release stops at its range's halt height, the supervisor starts the next release on the same data directory. A node joining from genesis replays the whole history with one command.

Built on [gno.land](https://gno.land).

## Status: milestone 4

Design and scope: [`docs/adr-upgrade-supervisor.md`](docs/adr-upgrade-supervisor.md) (milestone 1, ported from [gnolang/gno#6530](https://github.com/gnolang/gno/pull/6530)), the live halt below, [`docs/heal.md`](docs/heal.md) (heal, alerts, metrics) and [`docs/restore.md`](docs/restore.md) (snapshot restore).

What it does:

- **historical replay**: a node syncing from genesis switches release at every past halt the ledger records;
- **live halt switch**: at the chain's tip, a halt GovDAO votes is prepared ahead (the release its version floor names is resolved, its signature verified, its image pulled) and the node is switched to it when it reaches the halt;
- `--prepare-only`: the same preparation, but the node is stopped at the halt and the operator switches;
- **approved releases** (`--approved-releases`, off by default): a live halt switches only to a release the operator listed, by version and image digest, before it is pulled or its binary runs ([Approved releases](#approved-releases));
- **heal** (`--heal`, off by default): restarts a node stuck at the tip (behind its trusted peers, stuck in block sync, or with no trusted peer), within a restart budget kept in the state file; never at a halt, never while the halt state is unknown, never during a network stall ([`docs/heal.md`](docs/heal.md));
- **snapshot restore**: a sentry still behind its trusted peers after a restart is restored from a snapshot whose sha256 is checked (`--snapshot-restore`, off by default); a validator only when its operator runs `gnosupervisor restore`; the old db is kept aside until the restored node has caught up, and rolled back if it does not; `secrets/` is never touched ([`docs/restore.md`](docs/restore.md));
- alerts as log lines and, with `--webhook-url-file` or `GNOSUPERVISOR_WEBHOOK_URL`, as JSON posted to a webhook (a readable message for a Discord webhook), which `gnosupervisor test-alert` tries out; Prometheus metrics with `--metrics-addr`;
- runs as a systemd service or as the main process of a container (no Docker socket);
- pulls each release by image digest and verifies every byte against that digest; a release chosen by a vote must carry a signature of gnolang's release workflow for its own tag.

What it does not do yet:

- snapshot sources are not authenticated (sha256 integrity only);
- live halts are detected from the node's height and the chain's halt params over the node's RPC (the handoff of gnolang/gno#6528 is not used);
- no published, signed image of the supervisor itself.

A gnoland-1 replay from genesis, range by range, has not been run yet; the documented joining path is still in gno's [`misc/deployments/mainnet.gno.land/UPGRADES.md`](https://github.com/gnolang/gno/blob/master/misc/deployments/mainnet.gno.land/UPGRADES.md). Replay on a non-signing node.

## Install

```shell
CGO_ENABLED=0 go install github.com/samouraiworld/gno-node-supervisor/cmd/gnosupervisor@<commit or tag>
# or, from a checkout (static too: the release check's self-test runs the binary under Landlock):
make install
```

## Run

```shell
gnosupervisor run \
    --ledger   gno/misc/deployments/mainnet.gno.land/upgrades.json \
    --genesis  genesis.json \
    --data-dir gnoland-data \
    --cache-dir gnosupervisor-cache \
    -- --log-level info
```

- `--ledger`: the chain's `upgrades.json`, from a gno checkout you trust. The supervisor runs what it pins and never fetches it.
- `--genesis`: the genesis file the ledger records. Its `chain_id` and sha256 must match the ledger.
- `--data-dir`: the gnoland data directory, created on first start if missing. Its `config/config.toml` (if any) must have `halt_height = 0` and `skip_upgrade_height = 0`, and use the `pebbledb` backend.
- `--cache-dir`: where release images are extracted, one directory per image digest and platform. It must be owned by the supervisor's user and writable by no one else: the supervisor runs what it holds.
- Arguments after `--` are passed to `gnoland start`. `--data-dir`, `--genesis` and `--gnoroot-dir` are set by the supervisor.
- `--continue-after-halt <H>`: go on, on the same release, after a stop at height H that the ledger does not record (a pause). See below.
- `--release-policy <file>`: the signing identity a release must have to be run after a live halt (see below). Default: gnolang's release workflow, on the public-good Sigstore.
- `--prepare-only`: at a live halt, prepare and verify the release, stop the node, and wait for `gnosupervisor switch`.
- `--switch-after <urls>` (validator only: its sentries' RPC URLs, comma-separated, no credentials, query or fragment), `--switch-wait` (10 min; 0: no limit): at a live halt, the validator starts the new release only once its sentries run it. See [A validator after its sentries](#a-validator-after-its-sentries), which also describes the signer checks of a node with an external signer.
- `--approved-releases <file>`: the releases a live halt may switch to, `vX.Y.Z@sha256:<digest>` per line (see [Approved releases](#approved-releases)). Default: any release the release policy accepts.
- `--version-check-user` (`61000:61000`), `--version-check-same-user`, `--version-check-without-landlock`: how the release check runs a release's binary before any switch (see [Artifacts](#artifacts)).
- `--poll-interval` (5 s), `--halt-confirm-after` (60 s): how often the node is polled, and how long it must sit at a scheduled halt before the halt is confirmed.
- `--platform` (default: the host's), `--registry` (a registry base URL replacing `https://<host>` of every image reference: a mirror), `--stop-timeout`, `--max-restarts`, `--log-format text|json`.
- `--heal`, `--role validator|sentry|snapshotter` (required with `--heal` or `--auto-patch`), `--node-name`, `--trusted-peers`, `--stuck-after` (10 min), `--max-restarts-per-hour` (3), `--max-plausible-gap` (10000), `--missed-blocks-alert` (20), `--downtime-alert-after` (5 min), `--metrics-addr`: heal, alerts and metrics, see [`docs/heal.md`](docs/heal.md). The webhook URL, which often carries a token, is never logged; it is read from one of two places, not both (see [Alerts](docs/heal.md#alerts)): `--webhook-url-file`, a file of one line, mode 600, owned by the supervisor's user; or the environment variable `GNOSUPERVISOR_WEBHOOK_URL`.
- `--snapshot-source` (`https://snapshots.gno.land`; an `https://` URL or an absolute directory; empty: no restore), `--snapshot-restore` (off; sentry with `--heal` only), `--restore-after` (20 min), `--max-restores-per-day` (1), `--restore-confirm-after` (20 min), `--min-free-after-restore` (10GiB), `--max-restore-regression` (2000 blocks), `--backups-keep` (1), `--snapshot-expand-ratio` (3): the snapshot restore, see [`docs/restore.md`](docs/restore.md).
- `--auto-patch` (off; needs `--role`), `--patch-ledger-url` (default: gno's published ledger, on gnoland-1 and onyx-1 only; `https://` only, or `http://127.0.0.1` and `http://[::1]` for a local devnet; no credentials in the URL), `--patch-check-interval` (1 h, at least 1 min), `--patch-window` (`07:00-11:00`, UTC), `--patch-delay` (24 h), `--patch-after` (validator only: its sentries' RPC URLs, comma-separated), `--patch-soak` (2 h): rolling patches, see [Rolling patches](#rolling-patches). Patch flags given without `--auto-patch` do nothing, which a warning says at start.

The supervisor takes a lock on the data directory, forwards `SIGINT`/`SIGTERM` to gnoland, and kills it after `--stop-timeout`. Logs go to stderr; gnoland's output is passed through.

## How it picks a release

For the node's last committed height `h` (read from the stopped node's state database), the release for block `h + 1` is the one `upgrades.Ledger.BlockRanges` assigns, unless the state file records a live switch the ledger does not record yet (see below). If rolling patches were released into that range, the last one is used. On gnoland-1 that gives:

| Blocks | Release |
| --- | --- |
| 1 – 36300 | v1.2.0 |
| 36301 – 113000 | v1.3.0 |
| 113001 – 162200 | v1.4.0 |
| 162201 – 1183000 | v1.5.1 |
| 1183001 – 1651500 | v1.7.1 |
| 1651501 – | v1.8.0 |

When gnoland exits, the supervisor reads the committed height again:

- at the end of the range, it moves to the next release (a node catching up exits with code 2 there);
- past the end, it stops;
- at a live halt the chain scheduled, it switches (see Live halts);
- after code 2 anywhere else, it stops: that is a halt neither the ledger nor the chain's params (as last read) explain, which may be an upgrade missing from your copy of the ledger. The stop is recorded in `gnosupervisor.halt` in the data directory, so running again refuses too. Update the ledger, or, if it was a pause, run again with `--continue-after-halt <H>`;
- any other exit restarts the same release with a backoff, up to `--max-restarts` times in a row without progress. With `--heal`, these restarts also count against the restart budget, and running out of either stops the supervisor for good (`alert=crash-loop`, exit code 3) until `gnosupervisor resume`.

A node that has left block sync before a halt stays up there instead of exiting. The supervisor polls the node's RPC (`rpc.laddr`, which must listen on TCP for this) and stops a node idle at its range's end for 2 minutes. A node at a halt the ledger does not record and that was not scheduled with a version floor (read from the chain's halt params at every new height) is left up, and the stop is recorded in `gnosupervisor.halt` as above. On any range, a node that commits no block for 10 minutes is logged as an error.

## Live halts

A live halt is a GovDAO proposal that sets `node:p:halt_height` (H) and `node:p:halt_min_version` (the version floor). The ledger records it only after the chain has crossed it, so the supervisor reads both params over the node's RPC (`abci_query`) at every poll, on the ledger's last range.

1. **Scheduled.** When H is above the node's height, the halt is recorded in the state file (`alert=halt-scheduled`) and its release is prepared: the floor's tag in `ghcr.io/gnolang/gno/gnoland` is resolved to a digest, a signature of that digest is looked up (Sigstore bundles cosign attaches to the image) and verified against the release policy, and the image is pulled into the cache, and its binary is run once (`gnoland version`) and must report the floor's release (`alert=halt-ready`). A failure is retried with backoff (`alert=halt-not-ready`). With `--approved-releases`, the resolved version and digest must be listed before the image is pulled: a release that is not is never pulled nor run (`alert=halt-not-approved`, retried). A floor that is not above the running version, or a pre-release on gnoland-1, is refused. A re-vote replaces the pending halt; H set back to 0 drops it (`alert=halt-cancelled`), and so does a node that commits blocks past it on the release before it.
2. **Confirmed.** The node is at the halt when the params, read again, still name the pending halt, the node reports H (or H + 1 while in block sync), runs a release below the floor, and has committed no block for `--halt-confirm-after`; or when gnoland exits with code 2 after committing H (a node catching up halts there). The confirmation is written to the state file before the node is stopped. A node that stopped at H for another reason (a crash, a supervisor stopped before it confirmed) is not switched: the release before the halt is started again, which gnoland refuses while the halt holds, and the supervisor then stops (`alert=halt-state-unknown`, exit code 3) until the operator checks the chain's halt params and runs `gnosupervisor switch`.
3. **Switched.** The supervisor stops the node, checks that it committed H and that its config is still one it can run (`halt_height = 0`, `skip_upgrade_height = 0`, pebbledb), refuses a release that is not above the one the node runs (no downgrade), records the switch (`alert=switching`), verifies the cached image and its signature again, and starts the new release. It confirms the switch when the node runs and reports the new version (`alert=switch-started`), then when the node commits H + 2 (`alert=switch-done`): until 2/3 of the voting power has switched, the chain does not move, which can take hours (`alert=switch-waiting` every 15 minutes) and is no reason to act.

There is no way back across H: the old release refuses to start after it. If the new release keeps exiting before the switch is done, the supervisor stops after `--max-restarts` and stays stopped (`alert=switch-failed`) until the operator runs `gnosupervisor resume`.

The supervisor fails closed. Halt params it cannot read (the RPC does not answer, or does not listen on TCP) schedule and confirm nothing: a node at the tip stays at the halt, untouched; a node that exits there stops the supervisor, which records the halt it cannot explain (`gnosupervisor.halt`, as below). At the halt without a verified release, the node stays stopped while preparation is retried. A halt with an empty floor is a pause: no switch (`alert=halt-pause`); once the network resumes, run again with `--continue-after-halt H`.

### A validator after its sentries

At a live halt, each supervisor switches its own node. With `--switch-after`, a validator waits for its sentries: once its release is ready and the switch checks pass (no downgrade, floor, config, signer, below), it stays stopped at the halt until every URL answers `/status` on the chain, with a `build_version` that meets the floor and a `latest_block_height` at H or above (`alert=switch-waiting-sentries`, naming each node that is not ready and why). `catching_up` is not read: a sentry whose only peer is its stopped validator reports it until the chain moves. The nodes are read at once, every `--poll-interval`; a redirect is an error. A supervisor started at the halt, or restarted while it waits, waits again, and so does one whose halt is re-voted meanwhile; `--switch-wait` counts from the first wait at that halt, which the state file keeps (`wait_since`), so restarts do not stretch it. A hold (`gnosupervisor hold`) set while the node is stopped at the halt, during this wait or while its release is prepared or waits for its approval, takes effect at the next poll, as on a running node (`alert=operator-hold`). The time on hold does not count: once it is lifted (with `gnosupervisor unhold`, which records when in `gnosupervisor.unhold`), the validator waits for a full `--switch-wait` again, so it never starts because the wait ran out while it was held. After `--switch-wait` it goes on all the same (`alert=switch-sentry-timeout`); the approval and the switch checks are read once more before the switch is recorded. The wait keeps the validator from starting before the nodes it reaches the network through, a matter of liveness: double signing is the signer's to refuse (tmkms from its own state; with gnokms, gnoland's sign state file, which a switch keeps). With `--prepare-only`, the operator's `gnosupervisor switch` is the go-ahead and the supervisor does not wait. The URLs take no credentials, query or fragment (at most 16, duplicates dropped); alerts quote their scheme and host only.

A node whose config names an external signer (`tmkms_listener.listen_addr`, or `remote_signer`), or that ran with one, has its signer settings checked right before gnoland starts. A new release is refused on any of the two rules below: at a live switch, before the switch is recorded (and before the wait), and at every start of another release than the one the state file records as last started (`last_started`; so a ledger halt, a rolling patch), or the first start after a switch or a rolling patch it records. A release is recorded there once it ran: the node committed two blocks past the height it was started at (one may be the replay of a block it already held). A start that failed before that, or a supervisor killed meanwhile, leaves the record as it was, and the next start of that release is a new release's again. When the node's RPC does not listen on TCP, the release is recorded only once gnoland stops: after a power cut its next start is a new release's, refused if a key file came back meanwhile. A restart of the same release is refused on the second rule only (its settings changed); on the first, it starts (that release ran on this node) and `alert=signer-refusal-ahead` says the next new release will be refused. A state file with no `last_started` (written before v0.4.0, or new) counts its first start as a restart, except one of a switch or a rolling patch under way. A rolling patch the check would refuse is not applied (`alert=patch-signer-refused`, once): the running release goes on, and the patch is applied, with no `resume`, once the refusal is gone. With `--prepare-only` the operator decides at a halt and nothing is refused there, but rolling patches, which no operator starts, are checked all the same. If such a node dropped its external signer on purpose, start it once without `--prepare-only` (it stops with `switch-refused-signer`), then `gnosupervisor resume`. A refusal that cannot be written to the state file while the operator's hold is in place does not end the supervisor: gnoland stays stopped, the refusal is written and alerted as soon as it can be, and the supervisor ends on it once the hold is lifted, even if the settings were fixed meanwhile. If it still cannot be written then, the supervisor ends with the error of the write, and its next start checks the settings again. The rules:

- the config names an external signer and a local key file exists, even as a dangling link: the configured one (`priv_validator.local_signer`) or gnoland's default, `secrets/priv_validator_key.json`. The start is refused (`alert=switch-refused-key-file`, a stop). A release that did not know the external signer setting would sign with that file and a stale sign state. Keep the signer's own key backed up, remove the file, then run `gnosupervisor resume`;
- the state file records that the node ran with an external signer (`external_signer`, set at every start whose config names one) and the config no longer names one: the start is refused (`alert=switch-refused-signer`, a stop). Fix `config.toml`; or, if the node signs with its local key on purpose, `gnosupervisor resume` forgets the record.

Before every start, a `tmkms_listener.listen_addr` of `unix://<absolute path>` whose socket nobody listens on (a connect is refused) is removed, and the removal logged: gnoland does not remove it, and after a `SIGKILL` its next start fails with `address already in use`. A socket with a listener, of another user, or a path that is not a socket, is left in place. The checks read the files gnoland reads a moment later: they narrow the window in which a key file comes back, they do not close it; keep the key file away from the node. Never change the signer and the release in one operation: if the new release fails before it is recorded in `last_started`, going back to the previous one is a restart, which a key file put back does not stop.

### Release policy

By default a release must be signed by `https://github.com/gnolang/gno/.github/workflows/release-docker.yml@refs/tags/<version>` (issuer `https://token.actions.githubusercontent.com`), from source repository `https://github.com/gnolang/gno` and ref `refs/tags/<version>`, with a transparency log entry and a certificate timestamp of the public-good Sigstore instance. Its trusted root comes from Sigstore's TUF repository, fetched again every 24 hours, and is cached in `<cache-dir>/tuf`, so a signature is verified again offline before every start. The signature is kept next to the image in the cache.

`--release-policy` replaces any of these with a JSON file bound to one chain; the file, and the trusted root it names, must be writable by no one but their owner. The supervisor logs the policy at every start:

```json
{
  "chain_id": "test11",
  "repository": "ghcr.io/gnolang/gno/gnoland",
  "identity": "https://github.com/gnolang/gno/.github/workflows/release-docker.yml@refs/tags/{version}",
  "issuer": "https://token.actions.githubusercontent.com",
  "source_repository": "https://github.com/gnolang/gno",
  "allow_prerelease": true,
  "trusted_root": "/etc/gnosupervisor/trusted_root.json"
}
```

A devnet signs with a test identity: a `trusted_root` of its own and `"transparency_log": 0, "certificate_timestamps": 0`. These lower thresholds are refused without a custom trusted root and always on gnoland-1, where pre-releases are refused too. There is no way to skip the signature check.

### Approved releases

`--approved-releases <file>` names the releases a live halt may switch to. Without it, any release the release policy accepts is run, as before. With it, a release resolved for a live halt must also be listed in the file, version and image digest both:

```text
# reviewed 2026-12-21: gnolang/gno v1.9.0
v1.9.0@sha256:<64 hex digits>
```

One `vX.Y.Z@sha256:<digest>` per line; blank lines and lines starting with `#` are ignored. The file must be a regular file (not a symbolic link, so a Kubernetes ConfigMap is mounted with `subPath`), owned by root or by the supervisor's user, and writable by no one else. gnoland runs as the supervisor's user, so keep the file owned by root, in a directory owned by root. It is read at start (a broken file stops the supervisor) and again at every check, so an approval needs no restart; each check uses the file as it is then:

- before the pull: a release that is not listed, or listed at another digest, is not pulled and its binary never runs, not even in the release check's sandbox. Preparation is retried with backoff while the node runs, and at the halt the node stays stopped; `alert=halt-not-approved` is sent once for the release, once more when the node reaches the halt, then every 15 minutes, and each retry is logged. Adding the line is enough: the next retry, within a minute, prepares the release, and the switch follows;
- before every start while the halt is pending, and once more at the halt, once the release is ready and before the switch is recorded: an approval removed from the file by then stops the switch in the same way. Once the switch is recorded (`alert=switching`), the old node has been stopped past the halt it cannot cross, and the switch goes on;
- not for the releases the ledger pins (the ledger is the operator's already), the switches the state file records, or the release `gnosupervisor init` records (the operator names it there).

The gate trusts the state file, like the rest of the supervisor: whoever can write it (the supervisor's user, which gnoland shares today) can record a switch the gate never saw.

An approval names a release, not a halt: it holds for any halt whose floor is that version, until it is removed. Keep in the file only the release of the next halt, and remove it once the switch is done. Replace the file atomically (write a new file, then rename it over the old one), and deploy it to every node of the fleet, sentries and validators alike, before the halt: a node whose file does not list the release stays stopped at the halt, and a chain whose validators holding 2/3 of the voting power do not switch does not resume. The digest the supervisor resolves comes from the registry and its signature from gnolang's release workflow: approving it means checking it against a source that does not depend on either, such as the release announcement or a build of the tagged commit.

The gate and `--prepare-only` add up: with both, an approved release is prepared and the node stops at the halt for `gnosupervisor switch`. With the gate alone, an approved release switches with no operator at the halt. The `halt-not-approved` alert names the version and digest the supervisor resolved (`<version>@sha256:<digest> is not in <file>`): check that digest against gnolang's release before approving it.

### State file and operator commands

`gnosupervisor.state` in the data directory (JSON, mode 0600, owned by the supervisor's user; the data directory must be owned by that user and writable by no one else) records the live switches made, the pending halt and its prepared release, a switch in progress, and a stop only the operator lifts. It is written atomically before every action. A node whose committed height is below a switch the state file records (a data directory restored outside the supervisor) stops the supervisor; the supervisor's own restore refuses such a snapshot. A restore in progress (`restoring`) is resumed or undone from it ([`docs/restore.md`](docs/restore.md)). The release that runs block `h + 1` is the ledger's for the heights the ledger covers, and the state file's above the last halt the ledger records; a ledger and a state file that disagree on a halt both record stop the supervisor. A supervisor killed in the middle of a switch resumes it from the state file. A state file that records a downgrade (a switch whose release is not above the one it switched from, or not above the switch before it) is refused.

A stop the operator lifts makes `gnosupervisor run` exit with code 3, at once and at every restart. These commands take the data directory lock, so they refuse to run beside a supervisor (except `restore`, which needs one):

- `gnosupervisor status --data-dir <dir>` prints the state file, with the heal budget left (`heal_budget_left`) and, once auto-patch has run, the `patch` block (see [Rolling patches](#rolling-patches));
- `gnosupervisor switch --data-dir <dir>` approves the switch a `--prepare-only` supervisor stopped at, or a halt it could not confirm (`halt-state-unknown`); the next `run` switches;
- `gnosupervisor resume --data-dir <dir>` lifts another stop (a failed switch, a refused switch, a crash loop) or a heal that spent its budget (`heal-exhausted`), and clears the restarts and restores counted in the budgets; `--drop-restore` forgets a restore it cannot finish, after the operator put `db/` and the WAL back by hand; `--patch` forgets the rolling patches refused or withdrawn and deletes the stored ledger (`gnosupervisor.ledger.json`), and lifts nothing else;
- `gnosupervisor patch-veto --data-dir <dir> [--version vX.Y.Z] [--reason <text>]` forbids the supervisor to apply a rolling patch (all, or the one to that release); `--cancel` lifts the veto. Like `hold`, it takes no lock (see [Rolling patches](#rolling-patches));
- `gnosupervisor hold --data-dir <dir> [--reason <text>]` sets the operator's hold, the file `gnosupervisor.hold` in the data directory: a running supervisor stops gnoland at its next poll, and no supervisor starts gnoland while the hold is there, after a restart of the supervisor, of Docker or of the host as well. The supervisor keeps running (alert `operator-hold`, `gnosupervisor_state{state="held"}`); `status` shows the hold. `gnosupervisor unhold --data-dir <dir>` lifts it, and gnoland starts again at the next poll. Neither needs the data directory lock: both work beside a running supervisor. An unhold lifts only the hold it finds as it starts, not one set or confirmed since by `hold`: let every `unhold` you ran return before you run `hold`, or run `hold` again once it has. If `hold` exits with an error, do not start another node with the same key, whatever the supervisor reports, until `hold` succeeds. The hold keeps a validator taken out for a failover from being started again by its supervisor; it fences nothing else (a copy of the data directory, another host, a gnoland started outside the supervisor do not read it). With `restart: on-failure:5` (as in [`deploy/compose.yml`](deploy/compose.yml)), a container stopped with `docker compose stop` starts again after a reboot or a restart of dockerd, which a hold survives. Before starting another node with the same key, check that the supervisor acted on the hold (`gnosupervisor_state{state="held"}`, or the alert `operator-hold`), not `gnosupervisor_node_up` alone, which is 0 for a moment before every start. Run `hold` as the supervisor's user (`docker compose exec` does): a hold another user wrote holds all the same, but its reason cannot be read, and only that user can confirm it with `hold` (root cannot: it refuses to read the file of another user). The hold guards against restarts, not against a compromised node, which runs as the same user and could remove it. `hold` refuses a directory no supervisor ran on (no `gnosupervisor.lock`). A hold does not touch the state file or the halt marker (`gnosupervisor.halt`), which are read again once it is lifted; a hold set while a restored node waits for its catch-up lets that time run out, so the restore is rolled back after the hold;
- `gnosupervisor plan-removal --data-dir <dir> --until <48h|RFC 3339 time> [--reason <text>]` records a planned removal of the node's key from the validator set (a re-key): until then, `validator-not-in-set` is logged, not alerted; `--cancel` ends it. It takes no lock (see [`docs/heal.md`](docs/heal.md#planned-removal-from-the-validator-set));
- `gnosupervisor test-alert [--webhook-url-file <path>] [--node-name <name>]` sends one test alert to the webhook, waits for its answer and exits with code 1 if it was not accepted. It takes no lock and does not touch the data directory (see [Test the webhook](docs/heal.md#test-the-webhook));
- `gnosupervisor restore --data-dir <dir> [--force-network-stall]` asks the running supervisor to restore its node from the latest snapshot, with all the checks of heal's restore, and follows it to the end; this is the only way a validator is restored;
- `gnosupervisor init --ledger <upgrades.json> --version vX.Y.Z@sha256:<digest>` records the release of a node that crossed a halt the ledger does not record yet, without this supervisor; its signature must pass the release policy, and it must be a release tag above the ledger's last release (no pre-release on gnoland-1). A node past such a halt without that record runs the ledger's last release, which gnoland refuses to start.

## Rolling patches

A rolling patch is a release with no halt: `kind: rolling` in the ledger, with the same MAJOR.MINOR as the release before it (`v1.8.0`, then `v1.8.1`). Nodes on the old release and nodes on the patch serve the same blocks, so each node switches on its own, one after the other. Without `--auto-patch`, the supervisor runs a rolling patch only when the operator's `--ledger` lists it, or when the stored ledger an earlier `--auto-patch` run left in the data directory does (see Stored ledger below), from the next start. With `--auto-patch` (off by default; it needs `--role`, and on a validator trusted peers: `persistent_peers`, `private_peer_ids` or `--trusted-peers`; a validator's patch also waits until one of them works at its height (± 1), see `not-in-sync`), the supervisor fetches the chain's ledger itself and applies the patch with no operator at the node. The design and its reasons are in [`docs/adr-rolling-patch.md`](docs/adr-rolling-patch.md).

1. **Fetched.** Every `--patch-check-interval` (1 h, plus up to 10 % so that nodes do not all fetch at once), and only while the node runs the ledger's last range (a node replaying history takes no patch), the supervisor downloads the ledger. By default it is `https://raw.githubusercontent.com/gnolang/gno/chain/mainnet/misc/deployments/<folder>/upgrades.json`, `<folder>` being `mainnet.gno.land` on gnoland-1 and `onyx.gno.land` on onyx-1; any other chain needs `--patch-ledger-url`. The URL must be `https://`; plain `http://` is accepted only to `127.0.0.1` or `[::1]`, for a local devnet (`localhost` is refused). A URL with credentials (`user:token@host`) is refused; a token in the query is accepted, and alerts, logs, the state file and `status` show the URL with its query replaced by `xxxxx`; like any flag, the token is still visible to local users in the process list and in the service unit. A redirect is followed only on the scheme, host and port the fetch started from. A fetch has 30 s and at most 1 MiB.
2. **Accepted, or refused.** A fetched ledger is used only if it parses and passes gno's own checks, has the chain id and genesis sha256 of `--ledger`, keeps every entry of the ledger the node runs on (`--ledger`, or the ledger stored at the last patch) in the same place and unchanged, and agrees with every live switch the state file records. A fact still missing may be filled in later (an image digest, a halt time), but a known one may not change, and only the last entry may still wait for its build. Any other ledger is ignored and the node keeps running on the ledger it trusts: `alert=patch-source-refused` names the reason (`parse`, `invalid`, `chain-id`, `genesis`, `history` or `switches`; its error is cut to its first 512 bytes, on one line, with its full length), once per reason, then every 6 hours. After 24 hours without an accepted fetch (the source down, or every fetch refused), `alert=patch-source-unreachable` is raised, then every 6 hours. A remote ledger never stops the supervisor.
3. **Announced.** The candidate is the last rolling entry of the range the node runs that has an image digest. It must be above the running release (`alert=patch-refused reason=downgrade` otherwise) and, on gnoland-1, not a pre-release (`reason=version`). The supervisor records it in the state file with the time it saw it (`seen_at`) and raises `alert=patch-available` once, with the `version@digest`, the release it replaces (`from`), `apply_after` (`seen_at` + `--patch-delay`), and the `patch-veto` command that stops it.
4. **Checked and prepared.** At once, so that the restart later costs only a stop and a start: the entry's image tag (its `image.ref`, through `--registry` when set) must resolve in the registry to the entry's digest (`reason=digest`); with `--approved-releases`, the patch must be listed before it is pulled (`reason=not-approved`); then the image is pulled by digest, its signature must pass the release policy, as for a live halt, and its binary must report the entry's version (`reason=prepare`). The signature is required because a fetched ledger is not the operator's: a release `--ledger` pins needs none. It is looked up in the release policy's repository: an entry whose image is published in another repository is refused (`reason=prepare`). A failure raises `alert=patch-refused` once per reason, and is retried with backoff. When every check passes: `alert=patch-ready`.
5. **Gated.** The patch restarts the node at the first moment every check below holds. While a patch is ready, the checks are run every minute, in this order; the first that fails is the `reason`, and each blocked check is logged:
   - `vetoed`: an operator's veto covers the patch (see below): `alert=patch-vetoed`, once per veto;
   - `delay`: less than `--patch-delay` (24 h) since `seen_at`: logged only, as `patch-available` already said when;
   - `window`: the time is outside `--patch-window` (`07:00-11:00`, in UTC, every day; it may wrap past midnight, as `22:00-02:00`; the same start and end, as `00:00-00:00`, is the whole day): logged only;
   - `not-in-sync`: the node's RPC does not answer, it is catching up, it is behind its trusted peers, or its last block is older than `--stuck-after` (or more than a minute ahead of the supervisor's clock); on a validator, also while no trusted peer works at its height (± 1) (its own fresh block does not show it is not behind the network);
   - `role-mismatch`: the node is in the validator set (its voting power is above 0) but runs with another `--role`: a validator run as a sentry would restart with no wait for its sentries. The patch waits until the node runs with `--role validator`;
   - `halt-params-unreadable`: the chain's halt params cannot be read;
   - `halt-scheduled`: the state file has a halt pending or a switch under way, the data directory has a halt the ledger does not explain (`gnosupervisor.halt`), or the chain's `halt_height` is above the node's height minus 2 (gno leaves `halt_height` set after its halt: a halt the node has crossed is past). A patch that a halt overtakes is dropped: the next range has its own release;
   - `recent-switch`: a live switch in the last 24 hours;
   - `daily-limit`: a patch restart in the last 24 hours (kept in the state file, so a restart of the supervisor does not reset it);
   - `held`: the operator's hold; `stopped`: a stop only the operator lifts; `restoring`: a snapshot restore in progress;
   - `heal`: heal spent its restart budget, or restarted the node in the last hour;
   - `waiting-sentries`: a validator waits for its sentries (see below): `alert=patch-waiting`, with what each sentry reports, then every 6 hours.

   Every other reason raises `alert=patch-deferred` with the reason and `apply_after`, once per reason, then every 6 hours while it lasts. Right before the restart, `--approved-releases` is read again: a patch no longer listed is refused (`reason=not-approved`) and prepared again.
6. **Applied.** The supervisor stops gnoland and checks once more that the patch is still the candidate, that the ledger runs it from the next block, that no veto or hold has appeared, that no halt, switch, stop or restore has become known meanwhile (then `alert=patch-deferred` with the gate's reason, such as `halt-scheduled`), and, with `--approved-releases`, that the patch is still listed; if not, the same release starts again and the patch waits for the next accepted fetch. Then it records the restart in the state file, stores the accepted ledger (below) and starts the patch: `alert=patch-applying`. `validator-down` is held back for this planned restart: it is not raised for the first `--downtime-alert-after` + 10 minutes. When the node reports the patch's version and has committed 2 blocks past the height it stopped at: `alert=patch-applied`. A ledger that cannot be stored stops the patch on this node (`alert=patch-refused reason=store`; the old release starts again) until the supervisor is restarted. A ledger written in place whose directory then cannot be synced is stored all the same: the patch is applied, and the log warns that a power loss may undo it (the next start then runs the release before it and clears the record).
7. **Rolled back.** For 1 hour after its restart, whether `patch-applied` was sent or not, the patch is on trial: every exit counts toward its rollback, with or without blocks committed since the last start, and a panic (exit code 2) counts as a crash unless the chain's halt params put a halt at the height the node stopped at (then it is a halt the ledger does not record, as for any release). A patch that keeps exiting within that hour (`--max-restarts` in a row, or heal's restart budget), or that cannot be prepared again right after its restart, is rolled back, with no stop: it is refused for this node, the release before it starts again (allowed: same range, same blocks), and `alert=patch-failed` gives the exit code or the error and the release it went back to (`back_to`). The release before it is the one the node ran before the patch: any other patch of the range released in between, which was never the candidate, is refused with it and does not start in its place. While the patch is on trial, a newer patch of the range is not announced: it would replace the record the rollback reads. It is announced at the first fetch after the hour. A patch that hangs instead of exiting is left to heal, and no rollback happens. The supervisor does not try that patch again, even after a restart, until `gnosupervisor resume --patch`. After the hour the patch is an ordinary release: a crash is an ordinary crash, with `crash-loop` as usual, and a panic after committing blocks is a halt the ledger does not record, which stops the supervisor. A restart not confirmed by `patch-applied` within the hour is no longer a planned restart (this is logged): `validator-down` as usual. A supervisor that is down for more than that hour between `patch-applying` and the confirmation never sends `patch-applied`: the node runs the patch from the stored ledger all the same, and only the log says that the restart was not confirmed in time.

**Sentries first.** Sentries and snapshotters do not wait for anyone: they patch in the first window after the delay. A validator lists the RPC URLs of its own sentries in `--patch-after`, comma-separated (`http://` or `https://`, no credentials in the URL; only with `--role validator`). It reads each sentry's `/status` at every check, and patches only once all of them report the patch's version, are on the same chain, are not catching up and have a last block younger than `--stuck-after` and not more than a minute ahead of the validator's clock (a sentry stalled with no peer still says it is not catching up), for `--patch-soak` (2 h) in a row, inside the window: with the defaults, two hours after the sentries, or in the next day's window. A sentry that is down, on another release, or that refused the patch keeps the validator on its release, which still works (`alert=patch-waiting`). A validator without `--patch-after` does not wait either.

**Veto.** `gnosupervisor patch-veto --data-dir <dir> [--version vX.Y.Z] [--reason <text>]` writes `gnosupervisor.patch-veto` in the data directory. While it is there, the supervisor applies no patch, or with `--version`, not the patch to that release; the node keeps running as it is. Run it again to replace the veto; `gnosupervisor patch-veto --data-dir <dir> --cancel` lifts it, and the next check, within a minute, may apply the patch. Like `hold`, it takes no lock, so it works beside a running supervisor; run it as the supervisor's user. A veto file that cannot be read, whose version is not a release tag, or whose reason is too long, vetoes every patch. The veto is per node: set it on every node that must not take the patch, within `--patch-delay` of `patch-available`. It does not undo a patch already applied.

**Withdrawn.** A rolling entry removed from the published ledger before this node applied it cancels the patch (`alert=patch-withdrawn`, "cancelled before this node applied it"): within the delay, a withdrawal upstream stops the patch on every node. Removed after this node applied it, the node keeps the patch, `alert=patch-withdrawn` is raised once, and every later fetch that lacks it is set aside (`last_fetch_result` says so) until the operator runs `gnosupervisor resume --patch`.

**Status and metrics.** `gnosupervisor status` shows a `patch` block: the source URL, the last fetch and its result (`last_fetch`, `last_fetch_result`), the candidate `version@digest`, `seen_at`, its `state` (`none`, `waiting`, `ready`, `vetoed` (also for a veto file that cannot be read), `applying`, `applied` once the node runs it, or `failed` when it was rolled back; a version refused earlier, or a patch withdrawn after it was applied, is in `detail`, not in `state`; `ready` says the patch is prepared, not that the gate lets it through: the gate's reason is in the log, the alerts and `gnosupervisor_patch_state`), the veto if any, and the state file's record (`detail`: the refused versions, the last patch restart). `status` does not know `--patch-delay`: the time a patch may apply is `seen_at` + `--patch-delay`, as `patch-available` says and as `gnosupervisor_patch_apply_after_seconds` gives. With `--metrics-addr`, once auto-patch has first checked the ledger:

| Metric | |
| --- | --- |
| `gnosupervisor_patch_candidate_info{version}` | the patch the supervisor tracks, until the node runs it (`patch-applied`); a rolled-back patch stays shown with `failed` |
| `gnosupervisor_patch_apply_after_seconds` | Unix time from which the patch may restart the node: `seen_at` + `--patch-delay` (0: no patch waits) |
| `gnosupervisor_patch_state{state}` | `none`, `waiting` (the delay, the window, the sentries, or the gate open; also while the patch is still being prepared or its preparation is retried, after `reason=store` until the supervisor restarts, and after a refusal at the check once the node stopped, until the next accepted fetch), `deferred` (any other reason), `vetoed`, `applying`, `failed` (rolled back) |
| `gnosupervisor_patch_source_last_ok_seconds` | Unix time of the last accepted fetch (0: none yet) |

**Stored ledger.** When a patch is applied, the ledger that brought it is stored in the data directory as `gnosupervisor.ledger.json` (mode 0600, written atomically). At every start, with or without `--auto-patch`, it is used in place of `--ledger` when it extends it, so a restarted supervisor keeps running the patch. An operator who updates `--ledger` past it wins, as before. So does an operator whose `--ledger` ends with an entry still pending its build (often the next coordinated upgrade) that the stored ledger does not keep: the stored ledger is set aside, left in place, the node runs on `--ledger`, and `alert=patch-source-refused reason=stored` says so at that start. A stored ledger that conflicts with `--ledger` (neither extends the other) makes the supervisor refuse to start: it is state this node made, so the operator decides, by updating `--ledger` or by running `gnosupervisor resume --patch`. `gnosupervisor resume --data-dir <dir> --patch` forgets the patches refused (`patch-failed`) or withdrawn, and deletes the stored ledger, so that the next start takes `--ledger` again. It lifts no stop. It takes the data directory lock: stop the supervisor first.

**A change for every node, with or without `--auto-patch`.** A node that crossed a live halt the state file records now runs the last rolling patch its ledger (`--ledger`, or the stored ledger) lists for that range, when it is above the halt's release. Before, it kept the halt's release. An operator who adds a rolling patch to `--ledger` therefore gets it at the next start of the supervisor.

## Artifacts

Each release is pulled from its ledger image digest (or, after a live halt, the digest the state file records) (`ghcr.io/gnolang/gno/gnoland@sha256:…`) over the registry HTTP API, with no container runtime. The index, the platform manifest and every layer are checked against their digests. Only `/usr/bin/gnoland` (a static binary) and `/gnoroot` (from the same commit: the stdlibs before v1.9.0; embedded in the binary from v1.9.0) are extracted. The supervisor does not check what `/gnoroot` holds, since that layout changes between releases. It runs the extracted binary once instead: `gnoland version`, in a sandbox, with a 30 s timeout and at most 4 KiB of output. The version it prints, build metadata aside, must be the release the ledger entry or the signature binds to the digest; anything else (a mismatch, an error, a timeout, output it cannot read, a sandbox that cannot be applied) refuses the release. The release's files are hashed again after the run: a run that changed them is refused. A cached artifact is re-hashed before each use; the version its binary printed is kept in its record, so a cached artifact is not run again. An artifact cached by a supervisor that ran the binary outside this sandbox (as root, before it existed) is pulled and checked again.

The sandbox runs the binary as `--version-check-user` (default `61000:61000`; never root, never the supervisor's own user; a uid and gid no other process on the host uses: a container shares the host's users, so another process of that uid could signal or trace the run, and the process limit counts every process of that uid; `run` warns about `65534`, nobody), with `GOMAXPROCS=2` as its only environment, in `/`, with no capability, `no_new_privs`, at nice 19, and:

- Landlock: no file opened but the binary itself, so not the data directory, its keys, the cache or `/proc` (on kernels with Landlock ABI 4 or later, no TCP either). Landlock does not cover metadata: `stat` of any path still works;
- a seccomp filter: no socket of any family (no network: the binary shares the node's network namespace), nor any socket call (`connect`, `send*`, `recv*`, ...) on a descriptor it would have inherited (none reaches it: every descriptor but the output and the binary is closed on exec); no new process (threads only, no `clone` flag above the low 32 bits), session or process group; no signal, `prlimit`, priority or scheduling change aimed at another process, no `F_SETOWN`; no change of a file's mode, owner, times or extended attributes (`setxattrat` and `removexattrat` included), no truncation by path; no System V or POSIX IPC, no `PR_SET_PDEATHSIG` (the binary gets SIGKILL if the supervisor dies); no user, group or capability change, `ptrace`, namespace, `io_uring`, BPF or keyring;
- the binary must be an ELF executable;
- limits: 64 threads of that uid, far below the Ansible role's container limit of 512, which the node shares (none with `--version-check-same-user`: the uid's count includes the supervisor's and the node's; the address space and the unit's or container's task limit bound them), 2 GiB of address space, 60 s of CPU, 64 open files, no byte written to any file, no core dump, no locked memory or message queue.

To switch user, the supervisor needs `CAP_SETUID` and `CAP_SETGID` (and nothing else: a run past its timeout is killed through a helper started as the same user before the run, so the run cannot keep it from starting by using up the process limit). The gnosupervisor Ansible role runs it as root with `cap_drop: [ALL]` and these two added back. gnoland, the node, also root, does not get them: the supervisor starts it through a relay (itself again) that drops every capability and sets `no_new_privs` before executing it, so execve cannot give root its capabilities back. The node therefore runs with no capability whatever the supervisor holds: its data directory must belong to its user, and it cannot bind a port below 1024. A supervisor that cannot switch user (a non-root user: the image's default, Docker gives such a user no capability; [`deploy/gnosupervisor.service`](deploy/gnosupervisor.service)) needs `--version-check-same-user`: the binary then runs as the supervisor's user, which owns the data directory, so Landlock is required, and no thread limit applies (the uid's count includes the supervisor's and the node's). On a validator, prefer a user switch. A kernel without Landlock refuses every release unless `--version-check-without-landlock` is set; the binary then sees every file its user may read. `gnosupervisor run` tests the sandbox at start: it applies it once without running a binary, then runs its own binary in it exactly as it runs a release's (`gnoland version` through `execveat`, under every limit), which checks from inside that the sandbox holds (no new privileges, the seccomp filter, no capability, not root) before it prints a fixed self-test version. The supervisor's binary must be executable by `--version-check-user` (mode 0755, as in the image; check it after `make install` under a restrictive umask): the sandbox's helpers are that binary, run as that user, so otherwise the test fails and every release is refused. It logs `release check sandbox ready` when the test passes (a deployment's readiness check can require that line), or an error and the alert `version-sandbox-failed` when it fails: the node runs, but the release check most likely refuses every release (`halt-not-ready`, before the halt) until it is fixed. The test runs again, in the background, after a halt's release is prepared or checked again (never before: both take the release check's lock), and at each switch (alert only: the release starting then was checked before, and the switch does not wait); a lasting failure is raised again every 30 minutes, and `gnosupervisor_version_sandbox_ok` holds the last result. A supervisor built with cgo (dynamically linked) cannot run under Landlock, which a static gnoland can: its test stops before running the binary, it logs a warning, and `gnosupervisor_version_sandbox_ok` stays 0. A run that waits for the release check's lock held by another supervisor sharing the cache gives up after 75 seconds (the bound of one run, its stop included): the halt's preparation retries, while a release needed at the start fails the run (the supervisor exits, and its service restarts it). A supervisor's own runs wait for each other without that bound. The image is static; build the binary with `CGO_ENABLED=0` (as `make build` and `make install` do). Earlier versions ran the binary in a `.version-*` directory of the cache; the supervisor removes those left behind.

## Containers

The image built by [`deploy/Dockerfile`](deploy/Dockerfile) has `gnosupervisor` as its entrypoint and holds no gnoland: the supervisor pulls the releases itself, and gnoland runs as its child. No Docker socket is needed. The image runs as uid 65532 and declares the volumes `/data` (gnoland data) and `/cache` (release cache). As uid 65532 it cannot switch user, so [`deploy/compose.yml`](deploy/compose.yml) sets `--version-check-same-user`.

```shell
docker build -f deploy/Dockerfile -t gnosupervisor .     # development build
GNOSUPERVISOR_IMAGE=gnosupervisor LEDGER=$PWD/upgrades.json GENESIS=$PWD/genesis.json \
    docker compose -f deploy/compose.yml up
```

In production, pin the image by digest (`GNOSUPERVISOR_IMAGE=<image>@sha256:…`): the supervisor decides which binary runs the node.

[`deploy/compose.yml`](deploy/compose.yml) runs a non-signing node; its `--lazy` creates the node's config and keys on first start and must not be used on a validator. Its restart policy, `on-failure:5`, is an exception to gno's `misc/deployments/mainnet.gno.land/VALIDATOR.md` ("no restart policy"), which exists because Docker would bring an old gnoland back after a halt: here Docker restarts the supervisor, which reads the release to run from the data volume. [`deploy/gnosupervisor.service`](deploy/gnosupervisor.service) is a systemd unit; it does not restart on exit code 3.

On SIGTERM the supervisor stops gnoland, then exits with code 143 (130 on SIGINT), not 0: the node is not done, so Docker's `on-failure` starts it again after a reboot or a restart of dockerd (with exit code 0 it would stay stopped). `docker compose stop` keeps the node stopped until then (Docker does not restart a container the operator stopped, but it does start it again when the daemon starts); to keep it stopped across reboots, use `docker compose down`, or a stop the operator lifts (exit code 3). The systemd unit counts 130 and 143 as success (`SuccessExitStatus`), so `systemctl stop` does not leave the unit failed. Set `stop_grace_period` above `--stop-timeout` (60 s by default; Docker's default grace period is 10 s). Replay on a non-signing node; the lock does not stop a second machine signing with the same key.

### Published images

Each release tag from `v0.2.1` on is published as `ghcr.io/samouraiworld/gno-node-supervisor:<tag>`, for linux/amd64 and linux/arm64, by [`.github/workflows/release.yml`](.github/workflows/release.yml). There is no `latest` tag, and a published tag is never pushed again. The workflow runs when an annotated tag `v*` on `main`'s first-parent history is pushed: `git tag -a`, push the tag, then create the GitHub release from it right away (a release created with a new tag in the web form makes a lightweight tag, which the workflow refuses; the release-notes job, the last one, finds no release if it runs before the release exists: re-run that job). If a run fails, use "Re-run failed jobs", not "Re-run all jobs": a new build gives a new digest. It pushes the image by digest, signs that digest with a keyless [cosign](https://github.com/sigstore/cosign) signature (GitHub OIDC, logged in the public Rekor transparency log), attaches a build provenance attestation and an SBOM, and only then sets the release tag. The digest and the commands below, filled in, are in the workflow run's summary and in the release notes.

Pin the image index's digest (the one the release notes give), never the tag, and verify it when you pin it. The signature binds the image to this workflow, run by the push of the release tag, at the tag's commit. Use cosign 3 or later (the signature is stored as a Sigstore bundle):

```shell
TAG=v0.2.1
IMAGE=ghcr.io/samouraiworld/gno-node-supervisor@sha256:<digest>
git fetch --force origin main "refs/tags/${TAG}:refs/tags/${TAG}"   # in a clone of this repository
COMMIT=$(git rev-parse "$TAG^{commit}")
git rev-list --first-parent origin/main | grep -qx "$COMMIT"   # the signed commit is one main held
cosign verify "$IMAGE" \
    --certificate-identity "https://github.com/samouraiworld/gno-node-supervisor/.github/workflows/release.yml@refs/tags/$TAG" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    --certificate-github-workflow-trigger push \
    --certificate-github-workflow-sha "$COMMIT"
gh attestation verify "oci://$IMAGE" --repo samouraiworld/gno-node-supervisor \
    --cert-identity "https://github.com/samouraiworld/gno-node-supervisor/.github/workflows/release.yml@refs/tags/$TAG" \
    --source-digest "$COMMIT" --deny-self-hosted-runners
```

The workflow's own checks (annotated tag, on `main`) run from the tagged commit's copy of the workflow, so they cannot stop someone who can push a tag on a commit whose workflow drops them. The repository's rulesets narrow who can: only admins create, move or delete `v*` tags, and `main` changes only through squash or merge pull requests. The `rev-list` check above is the verifier's own proof that the signed commit is one `main` held, not a commit from inside a merged branch. What a valid signature proves, then: this repository's release workflow built the image from that commit of `main`, on a GitHub-hosted runner, when a maintainer pushed the tag; it does not prove that anyone but that maintainer reviewed the release.

## Tests

```shell
make test                        # unit tests and a fake gnoland, no network
make lint
scripts/test-sandbox-container.sh     # the release check's sandbox as root, in a container (Docker)
```

`go test` as a normal user runs the release check's sandbox as that user. `scripts/test-sandbox-container.sh` runs the sandbox tests as root in a container hardened like the Ansible role's (no capability but `CAP_SETUID` and `CAP_SETGID`), where the binary runs as 65534; with `GNOSUPERVISOR_REAL_GNOLAND` set to a directory holding `gnoland-v1.8.1` and `gnoland-v1.9.0`, it also checks those real binaries.

`internal/supervisor/realchain_test.go` replays a real local chain across a real GovDAO halt. It needs a gno checkout (`GNOROOT`), for example at the commit `go.mod` pins:

```shell
export GNOROOT=/path/to/gno     # Linux only
scripts/devchain.sh up           # builds two gnoland versions, halts the chain by vote, upgrades it
REALCHAIN_ENV=${TMPDIR:-/tmp}/gnosupervisor-devchain-$(id -u)/run/nodeb.env \
    go test -tags realchain -run TestRealChainReplay -v ./internal/supervisor/
scripts/devchain.sh down --purge
```

`scripts/devnet-live.sh` runs the live halt switch on a real local chain: its only validator runs under the supervisor, a GovDAO proposal halts the chain with a version floor, and the release images come from a local registry, signed with a test identity (`scripts/testsign`: a throwaway certificate authority and a release policy bound to the chain `dev`). It needs Docker for the registry and the image builds, and the same `GNOROOT`:

```shell
export GNOROOT=/path/to/gno     # Linux only
scripts/devnet-live.sh setup     # binaries, registry, signed release images, test CA and policy
scripts/devnet-live.sh run A     # A voted halt, B pause, C halt params unreadable,
                                 # D supervisor killed mid-switch, E wrong signature
scripts/devnet-live.sh run H     # heal: F voted halt (heal holds back), G network stall
                                 # (alert, no restart), H node stuck behind its peer
                                 # (restart), I RPC hung (alert only), J crash loop
                                 # (budget, then crash-loop stop), K supervisor killed
                                 # mid-restart
scripts/devnet-live.sh run L     # restore, from a local snapshot server (needs zstd):
                                 # L sentry stuck behind A, restart then restore,
                                 # M wrong sha256 (refused, then heal-exhausted),
                                 # N too little free space (refused), O supervisor
                                 # killed mid-download, then right after the swap,
                                 # P validator: proposal only, then gnosupervisor
                                 # restore, Q gnosupervisor restore refused while a
                                 # voted halt is pending
scripts/devnet-live.sh rm-registry
```

## License

GNO Network General Public License, version 6 or later: see [`LICENSE.md`](LICENSE.md). This program links packages of [gno](https://github.com/gnolang/gno), whose license carries additional attribution terms.
