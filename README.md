# gno-node-supervisor

`gnosupervisor` runs a gnoland node across the coordinated upgrades recorded in a chain's upgrade ledger (gno's [`misc/deployments/<chain>/upgrades.json`](https://github.com/gnolang/gno/tree/master/misc/deployments)). It starts `gnoland start` on the release that runs the node's next block. When that release stops at its range's halt height, the supervisor starts the next release on the same data directory. A node joining from genesis replays the whole history with one command.

Built on [gno.land](https://gno.land).

## Status: milestone 1

This first version is the supervisor of [gnolang/gno#6530](https://github.com/gnolang/gno/pull/6530), moved to its own repository, with a container image and CI. Design and scope: [`docs/adr-upgrade-supervisor.md`](docs/adr-upgrade-supervisor.md).

What it does:

- **historical replay**: a node syncing from genesis switches release at every past halt the ledger records;
- runs as a systemd service or as the main process of a container (no Docker socket);
- pulls each release from its image digest and verifies every byte against that digest.

What it does not do yet:

- **no live halt switch**: a node at the tip that reaches a future GovDAO halt stays up, halted, on its release. The switch to the approved release is milestone 2. Do not run a validator under this version: it would stop at the next halt and miss blocks until someone switches it by hand;
- no autoheal (restart of a stuck node, snapshot restore), no cosign signature check, no metrics or alerts.

A gnoland-1 replay from genesis, range by range, has not been run yet; the documented joining path is still in gno's [`misc/deployments/mainnet.gno.land/UPGRADES.md`](https://github.com/gnolang/gno/blob/master/misc/deployments/mainnet.gno.land/UPGRADES.md). Replay on a non-signing node.

## Install

```shell
go install github.com/samouraiworld/gno-node-supervisor/cmd/gnosupervisor@<commit or tag>
# or, from a checkout:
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
- `--platform` (default: the host's), `--registry` (a registry base URL replacing `https://<host>` of the ledger's image references: a mirror), `--stop-timeout`, `--max-restarts`, `--log-format text|json`.

The supervisor takes a lock on the data directory, forwards `SIGINT`/`SIGTERM` to gnoland, and kills it after `--stop-timeout`. Logs go to stderr; gnoland's output is passed through.

## How it picks a release

For the node's last committed height `h` (read from the stopped node's state database), the release for block `h + 1` is the one `upgrades.Ledger.BlockRanges` assigns. If rolling patches were released into that range, the last one is used. On gnoland-1 that gives:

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
- after code 2 anywhere else, it stops: that is a halt the ledger does not record, which may be an upgrade missing from your copy of the ledger. The stop is recorded in `gnosupervisor.halt` in the data directory, so running again refuses too. Update the ledger, or, if it was a pause, run again with `--continue-after-halt <H>`;
- any other exit restarts the same release with a backoff, up to `--max-restarts` times in a row without progress.

A node that has left block sync before a halt stays up there instead of exiting. The supervisor polls the node's RPC (`rpc.laddr`, which must listen on TCP for this) and stops a node idle at its range's end for 2 minutes. A node at a halt the ledger does not record (read from the chain's `node:p:halt_height` at every new height) is left up, and the stop is recorded in `gnosupervisor.halt` as above. On any range, a node that commits no block for 10 minutes is logged as an error.

## Artifacts

Each release is pulled from its ledger image digest (`ghcr.io/gnolang/gno/gnoland@sha256:…`) over the registry HTTP API, with no container runtime. The index, the platform manifest and every layer are checked against their digests. Only `/usr/bin/gnoland` (a static binary) and `/gnoroot` (the stdlibs of the same commit) are extracted. A cached artifact is re-hashed before each use.

## Containers

The image built by [`deploy/Dockerfile`](deploy/Dockerfile) has `gnosupervisor` as its entrypoint and holds no gnoland: the supervisor pulls the releases itself, and gnoland runs as its child. No Docker socket is needed. The image runs as uid 65532 and declares the volumes `/data` (gnoland data) and `/cache` (release cache).

```shell
docker build -f deploy/Dockerfile -t gnosupervisor .     # development build
GNOSUPERVISOR_IMAGE=gnosupervisor LEDGER=$PWD/upgrades.json GENESIS=$PWD/genesis.json \
    docker compose -f deploy/compose.yml up
```

In production, pin the image by digest (`GNOSUPERVISOR_IMAGE=<image>@sha256:…`): the supervisor decides which binary runs the node. No image is published yet.

[`deploy/compose.yml`](deploy/compose.yml) runs a non-signing node; its `--lazy` creates the node's config and keys on first start and must not be used on a validator. Give the container no restart policy (see gno's `misc/deployments/mainnet.gno.land/VALIDATOR.md`): restarts belong to the supervisor. Set `stop_grace_period` above `--stop-timeout` (60 s by default; Docker's default grace period is 10 s). Replay on a non-signing node; the lock does not stop a second machine signing with the same key.

## Tests

```shell
make test                        # unit tests and a fake gnoland, no network
make lint
```

`internal/supervisor/realchain_test.go` replays a real local chain across a real GovDAO halt. It needs a gno checkout (`GNOROOT`), for example at the commit `go.mod` pins:

```shell
export GNOROOT=/path/to/gno     # Linux only
scripts/devchain.sh up           # builds two gnoland versions, halts the chain by vote, upgrades it
REALCHAIN_ENV=${TMPDIR:-/tmp}/gnosupervisor-devchain-$(id -u)/run/nodeb.env \
    go test -tags realchain -run TestRealChainReplay -v ./internal/supervisor/
scripts/devchain.sh down --purge
```

## License

GNO Network General Public License, version 6 or later: see [`LICENSE.md`](LICENSE.md). This program links packages of [gno](https://github.com/gnolang/gno), whose license carries additional attribution terms.
