# Heal (milestones 3 and 4)

Heal restarts a gnoland node that is stuck at the chain's tip. It watches the node through the node's own RPC, never through an outside one. It never acts at a halt, or when it cannot tell whether the chain is halted. A restart budget, kept in the state file, bounds what it does. A restart comes first; on a sentry that opted in, a snapshot restore comes next ([`restore.md`](restore.md)); a validator is restored by its operator only.

Heal is **off** unless `gnosupervisor run --heal` is given. Without the flag the supervisor still classifies the node, raises the alerts and serves the metrics below. It restarts nothing, and the restarts after a crash keep the milestone 2 rule.

## What the supervisor watches

Every `--poll-interval`, while the node runs the chain's last release (the one at the tip), it reads:

- `/status`: the last committed height, `catching_up`, the time of the last block, and the node's validator address;
- `/dump_consensus_state`: the height the node's consensus works on (committed + 1) and the same working height for each connected peer. Peer heights are compared with the node's own working height, from the same dump: compare like with like.

Peer heights are self-reported and unauthenticated. Only **trusted peers** count: the node's `persistent_peers` and `private_peer_ids` (from its `config.toml`), plus `--trusted-peers`. A peer that claims to be more than `--max-plausible-gap` blocks ahead (10,000 by default) is ignored.

Once the node has committed no block for `--stuck-after` (10 minutes by default), it is classified. A restart also needs restartable conditions without a break for that long: a change between two restartable conditions (a peer reconnects: `no-peers` then `behind-stuck`) keeps the count, and a non-restartable one starts it again.

| Condition | When | What heal does |
| --- | --- | --- |
| `behind-stuck` | not catching up, and most of the connected trusted peers work two or more blocks ahead | restart; still stuck `--restore-after` later at the same height (or in block sync with most trusted peers ahead): restore on a sentry with `--snapshot-restore`, alert `heal-restore-proposed` on a validator ([`restore.md`](restore.md)) |
| `sync-stuck` | catching up (block sync), no progress, and a trusted peer connected (with none, block sync never reports caught up: that is `no-peers`) | restart |
| `no-peers` | no trusted peer connected: no evidence either way | restart, except on a validator (alert `node-stuck`) |
| `network-stall` | most trusted peers work on our height (± 1): the network is stalled, not the node | alert `network-stall`, never restart |
| `unclear` | trusted peers split, a trusted peer whose state cannot be read, or connected peers with no consensus state yet | alert `node-stuck`, no restart |
| `rpc-hung` | the process runs, the RPC does not answer (a consensus deadlock hangs both calls) | alert `halt-unknown`, no restart (see below) |

A restarted validator loses its round state, and its signer then refuses the round regression. This is why a validator is never restarted while its network stalls, nor when it has no trusted peer to tell it the network runs. `--heal --role validator` is refused when the node has no trusted peer at all. `--heal` needs an explicit `--role`. A node that `/status` shows with voting power, but that runs with another role, raises `role-mismatch`, and heal never restarts it until it runs with `--role validator`.

## Halt guard (fail closed)

Before a restart, heal reads the chain's halt params again, over the same RPC. It does **not** restart the node when:

- the params cannot be read (the RPC does not answer, an `abci_query` fails or times out, or the RPC does not listen on TCP). The halt state is then unknown: heal raises `halt-unknown` and restarts nothing, **on every role** (stricter than the design's per-role table, by decision of 2026-12-10);
- the params set a halt H and the node has not committed H + 2 yet. This holds as soon as the node has executed the vote, while H is still ahead, and at H and H + 1. A node stuck below the block that executed the vote does not know of it: a restart then runs the release it already ran, which gnoland stops at H itself. The guard ends only when the node itself has committed H + 2, never on the peers' heights: upgraded peers work on H + 2 within seconds, long before the network resumes;
- the state file has a halt pending, a switch in progress, or a switch whose network has not resumed yet (the node has not committed the switch height + 2). The state file is checked again, under its lock, when the restart is recorded: a halt the live watcher records meanwhile still stops it;
- the data directory holds `gnosupervisor.halt`, a halt the ledger does not explain.

A voted halt is the upgrade path. The supervisor crosses it as the README describes, and heal stays out of the way.

## Restart, budget and stops

A heal restart is recorded in the state file **before** the node is stopped. The node is then stopped (SIGTERM, then SIGKILL after `--stop-timeout`) and started again on the release the state file and the ledger name, as after any stop. A supervisor killed during a restart takes its gnoland child with it. When it starts again, the restart is already counted.

- **Budget**: `--max-restarts-per-hour` (3) restarts in any sliding hour. With `--heal`, heal restarts and restarts after a crash share it. It lives in the state file, so a supervisor that crash-loops (systemd, Docker) cannot reset it.
- **Backoff**: the condition must hold `--stuck-after` before the first restart, then twice as long for each restart already made in the hour.
- **Heal budget spent** (`heal-exhausted`): heal stops acting and leaves the node running. The supervisor goes on following live halts, and keeps alerting. This survives restarts of the supervisor.
- **Crash budget spent** (`crash-loop`): with `--heal`, a gnoland that keeps exiting is restarted within the budget, then stopped for good, even when it commits blocks between exits. This is stricter than without `--heal`, where a node that makes progress is restarted without end. `gnosupervisor run` then exits with code 3, at once and at every restart, as for the other stops the operator lifts. A switch that fails within the budget stops with `switch-failed`, as before.

To lift either stop, stop the supervisor, then run `gnosupervisor resume --data-dir <dir>`. It also clears the restarts counted in the budget. `gnosupervisor status` prints the state file with `heal` (the restarts in the window, the budget the last run had, a heal stop) and `heal_budget_left`.

## Alerts

Every alert is a log line `alert=<event>`. With a webhook URL, the alert is also sent to that URL as an HTTP POST with a JSON body:

```json
{"event":"heal-restart","node":"sentry-1","role":"sentry","chain_id":"gnoland-1","height":1700123,
 "version":"v1.9.0","detail":"condition=behind-stuck for=10m2s","time":"2026-12-10T12:00:00Z"}
```

A Discord webhook refuses that body (status 400), so it gets a Discord message with the same values instead. No setting is needed: the format follows from the URL, `https://discord.com/api/webhooks/<id>/<token>` (also `discordapp.com`, the `ptb.` and `canary.` subdomains, and `/api/v10/`). The format chosen is logged at start (`msg="alert webhook" format=discord`). Any other URL gets the JSON above, including Discord's own `/slack` and `/github` forms, which expect other formats: use the plain webhook URL. The message mentions nobody and renders no markup or link from the values. A detail too long for Discord's 2000 characters is cut and marked `... (truncated)`; the log line has it whole. A webhook of a forum channel needs `?thread_id=<id>` at the end of the URL.

The URL is read at start, from one of two places (both set at once is an error):

- `--webhook-url-file <path>`: a regular file (a symbolic link to one is followed) holding the URL on one line; a trailing newline is trimmed. It must be owned by the supervisor's user (or by root, for a supervisor run as root), with no permission for group or others (`chmod 600`): the supervisor refuses to start otherwise, and says why. The path is on the command line, the URL is not.
- `GNOSUPERVISOR_WEBHOOK_URL`: the environment variable. The supervisor removes it before gnoland starts.

The two forms hide the token from different readers. gnoland runs as the supervisor's user, so it can read the file. It cannot read the variable: the variable is not in gnoland's environment, and the supervisor's own (`/proc/<pid>/environ`) is not readable by that user, as the supervisor is not dumpable. The variable shows, however, wherever the container's or the unit's configuration shows (`docker inspect`, the compose `.env` or environment file). Against a compromised gnoland, the variable is the stronger form, and the default to prefer; the file only keeps the token out of configuration dumps. A file the supervisor's user cannot own is refused, so a systemd credential (`LoadCredential=`, owned by root and opened to the user through an ACL) is not accepted. A separate user for gnoland (not yet available) would close the gap. The URL is never logged, and no error quotes it.

Alerts are queued and sent in the background with one retry, so a webhook that is down never holds the supervisor back. When the webhook limits the rate (status 429), the retry and the alerts queued behind it wait for the time it asks for, up to 1 hour; the queue holds 64 alerts, and those beyond are dropped and logged. At exit, the supervisor waits at most 15 seconds for the alerts still queued. An alert given up is logged as `alert webhook: not delivered`, with the status and the start of the webhook's answer, from which the URL and its token are removed (pieces of a token under 8 characters are not recognized). `--node-name` (default: the host name) and `--role` label every alert. They go to the webhook's operator with the validator address and error texts: set `--node-name` if the host name should not. gnoland gets no `GNOSUPERVISOR_*` variable. The supervisor being not dumpable costs no core dump of the supervisor, and `strace -p` or `gdb` on it need root (or `CAP_SYS_PTRACE`). A redirect from the webhook counts as a failed delivery and is not followed.

### Test the webhook

`gnosupervisor test-alert` sends one alert, `test-alert`, in the format of the real ones, and waits for the answer. It exits with code 0 if the webhook accepted it, and 1 with the status and the reason otherwise. It reads the URL as `run` does, so give it the same `--webhook-url-file`, or the same environment:

```sh
# compose, in a container of its own, with the service's environment and mounts:
docker compose run --rm --no-deps gnosupervisor test-alert --node-name sentry-1
# on a host, URL in a file, as the supervisor's user:
gnosupervisor test-alert --webhook-url-file /etc/gnosupervisor/webhook-url --node-name sentry-1
```

It runs beside a live supervisor: it takes no lock, and does not touch the data directory or gnoland. It checks the webhook and the way to it, not the running supervisor: one started before the URL was changed still uses the old URL.

Prefer `docker compose run` to `docker compose exec`: a command started with `exec` has the container's environment, `GNOSUPERVISOR_WEBHOOK_URL` included, and a compromised gnoland in the same container could read it from `/proc` in the moment before the command protects itself.

### Events

Heal raises the following alerts. A lasting condition is raised again every 30 minutes.

| Event | Meaning |
| --- | --- |
| `heal-restart` | heal recorded a restart and stops the node to start it again |
| `heal-exhausted` | heal wanted a restart (or a restore) the budget does not allow, or a restore was rolled back; heal stops |
| `heal-restore-*` | the snapshot restore's steps: see [`restore.md`](restore.md) |
| `crash-loop` | gnoland kept exiting beyond the budget; the supervisor stops (exit 3) |
| `network-stall` | the trusted peers are at our height: the network is stalled |
| `node-stuck` | stuck, but heal does not restart: heal is off, or the evidence is unclear |
| `halt-unknown` | stuck, and the halt state is unknown: no restart |
| `validator-down` | `--role validator`: gnoland has not run for `--downtime-alert-after` (5 min) |
| `validator-missing-signatures` | `--role validator`: `--missed-blocks-alert` (20) consecutive blocks without our signature. This alert and `validator-not-in-set` are raised again on a height that stopped moving; `new_blocks_checked=false` then says they repeat the last block checked, not a new one |
| `validator-not-in-set` | `--role validator`: the node's key is not in the validator set of the latest block checked; it signs nothing (alert only). Only logged during a planned removal (below) |
| `planned-removal-set` | `--role validator`: a planned removal is in force (`gnosupervisor plan-removal`); raised once per plan and per change of its end, and again after gnoland or the supervisor restarts |
| `planned-removal-expired` | the operator's planned removal ended with the key still out of the validator set; raised once, with `validator-not-in-set` at once (again if gnoland or the supervisor restarts within 30 minutes of the end; not at all past that) |
| `planned-removal-invalid` | the planned removal file cannot be read or trusted: no grace, `validator-not-in-set` is raised as usual |
| `operator-hold` | the operator's hold (`gnosupervisor hold`) keeps gnoland stopped; raised once per hold. `validator-down` is not raised while it lasts |

The halt and switch alerts of milestone 2 (`halt-scheduled`, `halt-ready`, `switching`, `switch-done`, `switch-failed`, and the others) go to the webhook too, and so does `version-sandbox-failed`: the self-test of the release check's sandbox failed (`at=start`, `at=halt` while a halt's release is prepared, `at=switch`), so the release check most likely refuses every release until it is fixed (README, Artifacts); raised again every 30 minutes while it lasts. At a switch it is an alert only: the release starting then was checked before.

With `--auto-patch`, the rolling patch alerts go to the webhook too: `patch-available`, `patch-ready`, `patch-deferred`, `patch-waiting`, `patch-applying`, `patch-applied`, `patch-refused`, `patch-vetoed`, `patch-withdrawn`, `patch-failed`, `patch-source-unreachable` and `patch-source-refused`; `patch-source-refused reason=stored` is also raised at start without `--auto-patch`, when the stored ledger is set aside. What each one means, and when it repeats, is in the README ([Rolling patches](../README.md#rolling-patches)). `validator-down` is held back during a patch's planned restart: it is not raised for the first `--downtime-alert-after` + 10 minutes.

The signature check reads the validator address from `/status`, never from a key file. It then reads each new block's commit (`/commit`), and the validator set (`/validators`) when the address is missing from the commit. It works with a remote signer (tmkms), where gnoland keeps syncing while the signer is unreachable. A block whose validator set lacks the address is no miss; while the latest block checked lacks it, `validator-not-in-set` is raised instead (a key that left the set, or a node started with the wrong key).

### Planned removal from the validator set

A re-key, or a validator taken out of the set on purpose, leaves the node's key out of the set for a while: `validator-not-in-set` would be raised every 30 minutes meanwhile. Before it, record the planned removal:

```sh
docker compose exec gnosupervisor gnosupervisor plan-removal --data-dir /data --until 48h --reason re-key
```

`--until` takes a duration from now or an RFC 3339 time, at most 30 days ahead; run it again to extend or shorten the grace, and `--cancel` to end it. It writes `gnosupervisor.planned-removal` in the data directory and works beside a running supervisor, which reads the file at every signature check. The supervisor raises `planned-removal-set` when it first sees the plan, so a plan set on the wrong node or by mistake shows where `validator-not-in-set` would. Until that time, a key out of the set is only logged; every other alert stays (`validator-missing-signatures` once the key is back and misses blocks, `validator-down`, and so on). When the time comes with the key still out, `planned-removal-expired` is raised once and `validator-not-in-set` at once, then every 30 minutes. A file set in the future, or ending more than 30 days from now (a clock that was wrong, a file written by hand), gives no grace. A key back in the set before then raises nothing. `gnosupervisor status` shows the planned removal; a file that cannot be read gives no grace and raises `planned-removal-invalid`. An example Prometheus rule for a grace about to end with the key still out:

```yaml
- alert: GnosupervisorPlannedRemovalEnding
  expr: gnosupervisor_validator_in_set == 0
    and gnosupervisor_planned_removal_until_seconds > time()
    and gnosupervisor_planned_removal_until_seconds - time() < 3600
```

## Metrics

`--metrics-addr 127.0.0.1:9464` serves Prometheus metrics on `/metrics` (GET only; off by default). A listen address that is not loopback is logged as a warning. In a container, bind it on the compose network only, and never publish it on the host.

| Metric | |
| --- | --- |
| `gnosupervisor_state{state}` | `running`, `waiting` (node stopped), `heal-exhausted` or `held` (the operator's hold keeps the node stopped) |
| `gnosupervisor_running_version_info{version}`, `gnosupervisor_target_version_info{version}` | release running, release prepared for the pending halt |
| `gnosupervisor_pending_halt_height` | the halt the chain scheduled (0: none) |
| `gnosupervisor_node_up`, `gnosupervisor_node_height`, `gnosupervisor_last_block_age_seconds` | the node |
| `gnosupervisor_heal_condition{condition}`, `gnosupervisor_heal_blocked` | the heal class, and whether the halt guard holds heal back |
| `gnosupervisor_heal_restarts_total{reason}`, `gnosupervisor_heal_budget_left` | restarts by reason (a condition, or `crash`), restarts left |
| `gnosupervisor_alerts_total{event}`, `gnosupervisor_validator_missed_blocks`, `gnosupervisor_validator_in_set` | alerts, consecutive missed signatures, whether the node's key is in the validator set (`--role validator`) |
| `gnosupervisor_planned_removal_until_seconds` | `--role validator`: Unix time the operator's planned removal ends, past once it has ended (0: none, or a file that cannot be read) |
| `gnosupervisor_version_sandbox_ok` | 1 if the last self-test of the release check's sandbox ran a binary and passed, 0 if it failed or stopped at the dry run (a dynamically linked supervisor) (served once the first test ends; `gnosupervisor_validator_in_set` likewise once the first block is checked) |
| `gnosupervisor_restore_step{step}`, `gnosupervisor_restores_total{result}`, `gnosupervisor_restore_budget_left` | the snapshot restore ([`restore.md`](restore.md)) |
| `gnosupervisor_patch_candidate_info{version}`, `gnosupervisor_patch_apply_after_seconds`, `gnosupervisor_patch_state{state}`, `gnosupervisor_patch_source_last_ok_seconds` | `--auto-patch`: the rolling patch, when it may apply, its state, the last accepted fetch of the ledger (README, [Rolling patches](../README.md#rolling-patches)); served once auto-patch has first checked the ledger |

## Replacing the Ansible autoheal, node by node

The Ansible autoheal role of gno-validator-tools restarts a stuck node and restores a snapshot. It does not recognise a voted halt. Heal replaces its restart part, and its snapshot restore ([`restore.md`](restore.md)). Only one healer may act on a node at a time (design spec 6.1):

1. Run the supervisor on the node first without `--heal`: it raises `node-stuck`, `network-stall` and `halt-unknown` where it would act, while the Ansible timer still heals.
2. To switch the node over, disable that node's Ansible autoheal timer, then start the supervisor with `--heal`, and with `--role validator` on a validator. Set `persistent_peers` or `--trusted-peers` to the peers you trust: with none, every stall is `no-peers` and leads to a restart.
3. Roll out in this order: snapshotter node, then sentry, then validator, as for the live halts (`--prepare-only` first).

Nothing in gno-validator-tools changes for this milestone. An Ansible role that deploys the supervisor and turns the autoheal timer off is a follow-up.

## Limits

- The planned removal file, like the hold, sits in the data directory, which gnoland (run as the supervisor's user) can write: a compromised node could rewrite it again and again and silence `validator-not-in-set` for as long as it runs (each write raises `planned-removal-set`). This adds little: the signature check reads gnoland's own RPC, which such a node can fake anyway. `gnosupervisor_validator_in_set` still shows the key out of the set.

- Heal watches the node only on the chain's last release. A replay from genesis keeps the milestone 1 rules: restarts after a crash, and a stop at a ledger halt.
- A hung RPC is never healed: it leaves the halt state unknown. Alerts only.
- `no-peers` restarts a sentry or a snapshotter, never a validator.
- A halt voted for a later height turns heal off until the node has crossed it: a node stuck then is only alerted on.
- A heal stop or a crash-loop stop needs the supervisor stopped to be lifted: there is no inbound control channel.
- Peer evidence is a majority of the connected trusted peers, by count, not by voting power, and their heights are not checked against signed commits. A single connected trusted peer decides alone. Heal trusts the operator's choice of trusted peers; roll it out on a validator last (spec 6.1).
- `/dump_consensus_state` copies the whole round state under the consensus lock: it is read only when the node's height has not moved since the previous poll.
