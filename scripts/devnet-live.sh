#!/usr/bin/env bash
# Devnet acceptance of gnosupervisor's live halt switch (milestone 2): a local
# single-validator chain "dev" whose only node, A, runs under the supervisor
# from an early height. A GovDAO proposal halts the chain at H with a version
# floor; the supervisor resolves the floor's image tag on a local registry,
# verifies its Sigstore signature against a test CA, pulls it, and switches A
# to it at H.
#
# Usage: devnet-live.sh <command>
#   setup       build gnoland OLD/NEW + gnokey (devchain.sh build), the patches
#               P1/P2/P3 of OLD, gnosupervisor and testsign; start a local
#               registry; build and push the release images OLD, NEW, P1, P2
#               and P3; create the test CA and release policy
#   run <S>     run scenario S on a fresh chain, then stop it (KEEP=1 keeps it):
#                 A  voted halt with floor NEW: switch to NEW, the chain goes on
#                 B  halt with an empty floor (a pause): no switch, halt marker;
#                    then --continue-after-halt H resumes on OLD
#                 C  RPC on a unix socket: the halt params cannot be read; no
#                    switch at H, the node stays halted
#                 D  supervisor SIGKILLed mid-switch (KILL_AT=child: once the NEW
#                    child runs, the default; KILL_AT=idle: when it stops OLD);
#                    gnoland dies with it; a restarted supervisor completes it
#                 E  NEW signed by a wrong identity: halt-not-ready, no switch at
#                    H; then signed correctly: the switch happens
#               Heal (milestone 3), F on the chain above, G..K on a two-node chain:
#               A, the only validator, runs OLD natively; N, a full node whose
#               trusted peer is A (persistent_peers, through a TCP proxy that
#               can hold N's bytes to A), runs under the supervisor with
#               --role sentry --heal --stuck-after 1m:
#                 F  scenario A with --heal --halt-confirm-after 3m: the node sits
#                    at H for minutes with no peer; heal must not act, then the
#                    switch happens
#                 G  network-wide stall: A makes no empty block; N sees A at its
#                    own height: alert network-stall, no restart; a tx resumes it
#                 H  N stuck with A ahead: the proxy holds N's bytes to A, A's
#                    keep flowing; N stops committing: heal-restart, then N
#                    catches up once the proxy lets go
#                 I  N's gnoland stopped (SIGSTOP): its RPC hangs, the halt state
#                    is unknown: alert halt-unknown (rpc-hung), no restart
#                 J  N's gnoland SIGKILLed at every start: 3 restarts (the budget),
#                    then the sticky stop crash-loop (exit 3), kept across a
#                    restart of the supervisor, lifted by gnosupervisor resume
#                 K  as H, the supervisor SIGKILLed right after heal-restart: no
#                    gnoland survives, the restart stays counted, a new supervisor
#                    runs N
#               Snapshot restore (milestone 4), on the same two-node chain. A
#               snapshot of A's db (taken with A stopped) is served on
#               127.0.0.1:$SNAP_PORT; the proxy's "late" freeze lets a
#               restarted N reconnect to A but not sync. secrets/ and config/
#               must be unchanged at the end of each:
#                 L  N, a sentry with --snapshot-restore, stuck behind A: a
#                    restart, then a restore; N catches up on the snapshot
#                 M  the snapshot's sha256 is wrong: refused, db untouched;
#                    the next restore due spends no budget: heal-exhausted
#                 N  --min-free-after-restore beyond the disk: refused
#                 O  the supervisor SIGKILLed mid-download (slow server): the
#                    restart drops the restore, db untouched; then SIGKILLed
#                    right after the swap: the restart confirms the restore
#                 P  N with --role validator: heal-restore-proposed only, no
#                    restore by itself; gnosupervisor restore then restores it
#                 Q  a voted halt is pending: gnosupervisor restore is refused
#               Rolling patches, on the one-node chain: A runs under the
#               supervisor with --auto-patch, fetching the ledger a server on
#               127.0.0.1:$LEDGER_PORT serves (rollings of OLD: P1, P2, P3):
#                 R  rolling P1 served: patch-available, -ready, -applying,
#                    -applied; A runs P1
#                 S  rolling P3 signed by a wrong identity after P1: patch-
#                    refused, A stays on OLD
#                 T  A initialised on P2 (gnosupervisor init): a ledger adding
#                    P1 to OLD's range offers A no patch, no restart; a ledger
#                    that changes OLD's digest: patch-source-refused, A untouched
#                 U  a voted halt is scheduled above the tip, then P1 served:
#                    patch-deferred halt-scheduled, no restart
#               A validator after its sentry: N (sentry, --prepare-only) and A
#               (validator, --switch-after N) each under a supervisor:
#                 V  at the halt A waits (switch-waiting-sentries) while N is
#                    stopped; once the operator switches N, N runs NEW and A
#                    switches after it; the chain goes on
#                 W  N is never switched: after --switch-wait 30s A switches
#                    all the same (switch-sentry-timeout); the chain goes on
#                 X  gnosupervisor hold on A while it waits, longer than
#                    --switch-wait: held at the next poll, no switch; lifted,
#                    A waits again; held again, N switches but is not recorded
#                    as last started before the chain moves; lifted, A switches
#   status      supervisor state file, node A height and version
#   down        stop the supervisor and node A this script started
#   rm-registry remove the registry container and the release images
#
# Environment: GNOROOT (required by setup: a gno checkout at the commit go.mod
# pins), LIVE_DIR (default: gnosupervisor-live-<uid> in $TMPDIR), REGISTRY_PORT
# (5047), REGISTRY_NAME (container name, gnosupervisor-live-registry),
# OLD_VERSION (v9.0.0), NEW_VERSION (v9.1.0), A_RPC/A_P2P (46657/46656),
# N_RPC/N_P2P (46667/46666), W_RPC/W_P2P (46707/46706), PROXY_PORT (46676), SNAP_PORT (46686),
# LEDGER_PORT (46696), PATCH_VERSIONS (P1 P2 P3: v9.0.1 v9.0.2 v9.0.3),
# SUPERVISOR_BIN (another gnosupervisor binary to run, default the one setup builds),
# HALT_OFFSET (25). Linux only; needs docker (registry and image builds only:
# the supervisor itself pulls over the registry HTTP API), curl and jq; zstd and python3 for L..Q,
# python3 for R..U.
#
# Release images are pushed as 127.0.0.1:$REGISTRY_PORT/gnolang/gno/gnoland:<v>
# and hold what gnolang's Dockerfile.release puts in theirs: /usr/bin/gnoland
# and /gnoroot/{examples,gnovm/stdlibs,gnovm/tests/stdlibs,gno.land/genesis}.
# The supervisor maps ghcr.io to the registry with --registry.
set -euo pipefail
[ "$(uname -s)" = Linux ] || { echo "error: devnet-live.sh runs on Linux only" >&2; exit 1; }

SCRIPTS=$(cd "$(dirname "$0")" && pwd)
REPO=$(dirname "$SCRIPTS")
GNOROOT="${GNOROOT:-}"
R="${LIVE_DIR:-${TMPDIR:-/tmp}/gnosupervisor-live-$(id -u)}"
if [ -e "$R" ] && { [ -L "$R" ] || [ ! -O "$R" ]; }; then
	echo "error: $R is a symlink or is not owned by $(id -un)" >&2
	exit 1
fi
mkdir -p -m 700 "$R"
DEVCHAIN_DIR="$R/devchain"
BIN="$DEVCHAIN_DIR/bin" # gnoland-OLD, gnoland-NEW, gnokey (devchain.sh build)
TOOLS="$R/bin"          # gnosupervisor, testsign
SUPERVISOR="${SUPERVISOR_BIN:-$TOOLS/gnosupervisor}"
CA="$R/ca"              # test CA, trusted_root.json, policy.json
RUN="$R/run"            # one scenario's chain; removed by the next run
OLD="${OLD_VERSION:-v9.0.0}"
NEW="${NEW_VERSION:-v9.1.0}"
# Rolling patches of OLD (same MAJOR.MINOR), in increasing order.
read -ra PATCHES <<<"${PATCH_VERSIONS:-v9.0.1 v9.0.2 v9.0.3}"
# Checked here, before die exists: a missing patch would fail far from here.
[ "${#PATCHES[@]}" = 3 ] || {
	echo "PATCH_VERSIONS needs exactly three versions, got: ${PATCHES[*]}" >&2
	exit 1
}
P1=${PATCHES[0]} P2=${PATCHES[1]} P3=${PATCHES[2]}
CHAIN_ID=dev # r/gov/dao/init/v0 only works on chain "dev"
A_RPC="${A_RPC:-46657}" A_P2P="${A_P2P:-46656}"
N_RPC="${N_RPC:-46667}" N_P2P="${N_P2P:-46666}" PROXY_PORT="${PROXY_PORT:-46676}"
W_RPC="${W_RPC:-46707}" W_P2P="${W_P2P:-46706}"
SNAP_PORT="${SNAP_PORT:-46686}"
HALT_OFFSET="${HALT_OFFSET:-25}"
REGISTRY_PORT="${REGISTRY_PORT:-5047}"
REGISTRY_NAME="${REGISTRY_NAME:-gnosupervisor-live-registry}"
REG="http://127.0.0.1:$REGISTRY_PORT"
REPO_PATH=gnolang/gno/gnoland
IMAGE="127.0.0.1:$REGISTRY_PORT/$REPO_PATH"
TEST1_ADDR=g1jg8mtutu9khhfwc4nxmuhcpftf0pajdhfvsqf5
# Public test mnemonic shipped in the repo (gno.land/pkg/integration/node_testing.go).
TEST1_MNEMONIC="source bonus chronic canvas draft south burst lottery vacant surface solve popular case indicate oppose farm nothing bullet exhibit title speed wink action roast"
WRONG_SUBJECT="https://github.com/someone/fork/.github/workflows/release-docker.yml@refs/tags/{version}"

A_DIR="$RUN/nodeA" GENESIS="$RUN/genesis.json" KEYS="$RUN/gnokey-home" LOGS="$RUN/logs"
SUPLOG="$LOGS/supervisor.log"
SOCK="$RUN/rpc.sock" # scenario C
SUP_ARGS=()          # extra supervisor flags for the next sup_start
N_DIR="$RUN/nodeN"   # scenarios G..K: the supervised full node
W_DIR="$RUN/nodeW"   # scenarios R..U: A's trusted peer, native
SUP_DIR="$A_DIR"     # the data dir the supervisor runs (N_DIR in G..K)
FREEZE="$RUN/proxy.freeze" # while it exists, the proxy holds N's bytes to A
# Exact command prefixes stop_pid matches: a stale pid file never stops
# another process.
PROXY_CMD="python3 -I $SCRIPTS/devnet-proxy.py $PROXY_PORT"
KILLER="devnet-live-killer:$RUN"
SNAP_DIR="$RUN/snapshots"  # scenarios L..Q: what the snapshot server serves
SNAP_SLOW="$RUN/snap.slow" # while it exists, the server sends snapshots slowly
SNAP_CMD="python3 -I $SCRIPTS/devnet-snapserver.py $SNAP_PORT"
LEDGER_PORT="${LEDGER_PORT:-46696}"
LEDGER_WWW="$RUN/ledger-www" # scenarios R..U: what the ledger server serves
LEDGER_CMD="python3 -I -m http.server --bind 127.0.0.1 --directory $LEDGER_WWW $LEDGER_PORT"
# A non-root supervisor cannot switch user for the release check: it runs
# the release's binary as itself, under Landlock.
VC_ARGS=()
[ "$(id -u)" = 0 ] || VC_ARGS=(--version-check-same-user)

log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }
die() {
	log "ERROR: $*"
	# In a scenario, stop what it started (KEEP=1 keeps it).
	[ -z "${SCENARIO:-}" ] || [ "${KEEP:-}" = 1 ] || cmd_down
	exit 1
}
need_gnoroot() {
	[ -n "$GNOROOT" ] && [ -f "$GNOROOT/misc/govdao-scripts/set-halt.sh" ] ||
		die "set GNOROOT to a gno checkout (github.com/gnolang/gno)"
	GNOROOT=$(cd "$GNOROOT" && pwd)
	export GNOROOT
}

# ---------------------------------------------------------------- setup
cmd_setup() {
	need_gnoroot
	DEVCHAIN_DIR="$DEVCHAIN_DIR" OLD_VERSION="$OLD" NEW_VERSION="$NEW" "$SCRIPTS/devchain.sh" build
	mkdir -p "$TOOLS"
	local v
	for v in "$P1" "$P2" "$P3"; do # as devchain.sh builds OLD and NEW
		(cd "$GNOROOT" && CGO_ENABLED=0 go build -trimpath \
			-ldflags "-X github.com/gnolang/gno/tm2/pkg/version.Version=$v -X github.com/gnolang/gno/gnovm/pkg/gnoenv._GNOROOT=/gnoroot" \
			-o "$BIN/gnoland-$v" ./gno.land/cmd/gnoland)
	done
	# Static, as make build: a cgo binary cannot run under Landlock.
	(cd "$REPO" && CGO_ENABLED=0 go build -o "$TOOLS/gnosupervisor" ./cmd/gnosupervisor &&
		go build -o "$TOOLS/testsign" ./scripts/testsign)

	if [ -z "$(docker ps -q --filter "name=^${REGISTRY_NAME}$")" ]; then
		docker rm -f "$REGISTRY_NAME" >/dev/null 2>&1 || true
		docker run -d --name "$REGISTRY_NAME" -p "127.0.0.1:$REGISTRY_PORT:5000" registry:2 >/dev/null
		log "registry $REGISTRY_NAME on $REG"
	fi
	for _ in $(seq 30); do curl -fsS "$REG/v2/" >/dev/null 2>&1 && break; sleep 1; done

	# One build context: the gnoroot subset release images carry, and the
	# binaries. FROM scratch: gnoland is static (CGO_ENABLED=0).
	local ctx="$R/image-context"
	rm -rf "$ctx"
	mkdir -p "$ctx/gnoroot/gnovm/tests" "$ctx/gnoroot/gno.land/genesis"
	cp -r "$GNOROOT/examples" "$ctx/gnoroot/"
	cp -r "$GNOROOT/gnovm/stdlibs" "$ctx/gnoroot/gnovm/"
	cp -r "$GNOROOT/gnovm/tests/stdlibs" "$ctx/gnoroot/gnovm/tests/"
	cp "$GNOROOT/gno.land/genesis/genesis_balances.txt" "$GNOROOT/gno.land/genesis/genesis_txs.jsonl" \
		"$ctx/gnoroot/gno.land/genesis/"
	cat >"$ctx/Dockerfile" <<'EOF'
FROM scratch
ARG VERSION
COPY gnoland-${VERSION} /usr/bin/gnoland
COPY gnoroot/ /gnoroot/
ENTRYPOINT ["/usr/bin/gnoland"]
EOF
	for v in "$OLD" "$NEW" "$P1" "$P2" "$P3"; do
		cp "$BIN/gnoland-$v" "$ctx/"
		docker build -q --platform linux/amd64 --build-arg "VERSION=$v" -t "$IMAGE:$v" "$ctx" >/dev/null
		docker push -q "$IMAGE:$v" >/dev/null
		log "pushed $IMAGE:$v $(digest_of "$v")"
	done

	[ -f "$CA/policy.json" ] || "$TOOLS/testsign" ca --dir "$CA" --chain-id "$CHAIN_ID" >/dev/null
	log "release policy $CA/policy.json"
}

digest_of() { # digest_of TAG -> the manifest digest the registry serves for it
	curl -fsSI \
		-H "Accept: application/vnd.oci.image.index.v1+json" \
		-H "Accept: application/vnd.oci.image.manifest.v1+json" \
		-H "Accept: application/vnd.docker.distribution.manifest.list.v2+json" \
		-H "Accept: application/vnd.docker.distribution.manifest.v2+json" \
		"$REG/v2/$REPO_PATH/manifests/$1" | tr -d '\r' | sed -n 's/^[Dd]ocker-[Cc]ontent-[Dd]igest: //p'
}

sign() { # sign VERSION [--identity-subject URI] [--replace]
	"$TOOLS/testsign" sign --dir "$CA" --registry "$REG" --repo "$REPO_PATH" --tag "$@" >&2
}

# ---------------------------------------------------------------- helpers
port_free() { ! ss -ltnH "sport = :$1" | grep -q .; }

status_json() { # the node's /status, over TCP or, in scenario C, the socket
	if [ -S "$SOCK" ]; then
		curl -fsS --max-time 2 --unix-socket "$SOCK" http://localhost/status 2>/dev/null
	else
		curl -fsS --max-time 2 "http://127.0.0.1:$A_RPC/status" 2>/dev/null
	fi
}
height() { status_json | jq -r '.result.sync_info.latest_block_height' 2>/dev/null || true; }
# The release version is build_version (tm2/pkg/version.Version, set by the
# release build); node_info.version is tm2's protocol version, the same in
# every release.
node_version() { status_json | jq -r '.result.build_version' 2>/dev/null || true; }

wait_height() { # wait_height TARGET TIMEOUT
	local i h
	for ((i = 0; i < $2; i++)); do
		h=$(height)
		[ -n "$h" ] && [ "$h" -ge "$1" ] && return 0
		sleep 1
	done
	return 1
}

wait_log() { # wait_log ERE TIMEOUT -> succeeds once the supervisor log matches
	local i
	for ((i = 0; i < $2 * 10; i++)); do
		grep -qE "$1" "$SUPLOG" 2>/dev/null && return 0
		# The supervisor exited: the line will not come.
		kill -0 "${SUP_PID:-0}" 2>/dev/null || { grep -qE "$1" "$SUPLOG" 2>/dev/null; return; }
		sleep 0.1
	done
	return 1
}

# Signal lines of the supervisor log: alerts, switch steps, errors, warnings.
show_log() {
	# The supervisor's own lines (slog, component=gnosupervisor), its exit
	# error (a line that starts with a letter: gnoland's lines start with a
	# date), and the script's start markers.
	grep -E '(component=gnosupervisor|^-- |^[a-z])' "$SUPLOG" | grep -vE 'release policy from|^(github\.com|runtime|panic|goroutine|main\.)' |
		sed -E 's/^time=[^ ]+ //; s/ component=gnosupervisor//' | cut -c1-400 >&2 || true
}

init_node() {
	local g="$BIN/gnoland-$OLD" c=(--config-path "$A_DIR/config/config.toml")
	mkdir -p "$A_DIR"
	"$g" config init "${c[@]}" >/dev/null
	"$g" secrets init --data-dir "$A_DIR/secrets" >/dev/null
	"$g" config set "${c[@]}" rpc.laddr "tcp://127.0.0.1:$A_RPC" >/dev/null
	"$g" config set "${c[@]}" p2p.laddr "tcp://127.0.0.1:$A_P2P" >/dev/null
	"$g" config set "${c[@]}" p2p.pex false >/dev/null
	"$g" config set "${c[@]}" consensus.timeout_commit 1s >/dev/null
}

proc_is() { # proc_is PID PREFIX: PID runs a binary whose path starts with PREFIX
	kill -0 "$1" 2>/dev/null && tr '\0' ' ' <"/proc/$1/cmdline" 2>/dev/null | grep -q "^$2"
}

stop_pid() { # stop_pid NAME PREFIX
	local f="$RUN/$1.pid" pid i
	[ -f "$f" ] || return 0
	pid=$(cat "$f")
	if proc_is "$pid" "$2"; then
		kill -TERM "$pid"
		for ((i = 0; i < 70; i++)); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
		kill -0 "$pid" 2>/dev/null && kill -KILL "$pid"
		log "stopped $1 (pid $pid)"
	fi
	rm -f "$f"
}

gk() { GNOHOME="$KEYS" "$BIN/gnokey" "$@"; }

tx() { # tx <maketx args...>; empty password on stdin
	echo "" | GNOHOME="$KEYS" "$BIN/gnokey" maketx "$1" -insecure-password-stdin \
		-gas-fee 10000000ugnot -gas-wanted 100000000 -broadcast \
		-chainid "$CHAIN_ID" -remote "tcp://127.0.0.1:$A_RPC" "${@:2}"
}

qparam() { gk query "params/$1" -remote "tcp://127.0.0.1:$A_RPC" 2>/dev/null | sed -n 's/^data: //p'; }

# ---------------------------------------------------------------- chain
# chain_up: a fresh chain. Node A runs OLD natively with --lazy just long
# enough to write the genesis and make test1 the GovDAO member, then stops;
# the ledger pins OLD's image digest.
chain_up() {
	[ -x "$SUPERVISOR" ] && [ -f "$CA/policy.json" ] || die "run '$0 setup' first"
	[ -n "$(digest_of "$OLD")" ] || die "$IMAGE:$OLD is not in the registry; run '$0 setup'"
	cmd_down
	for p in "$A_RPC" "$A_P2P"; do port_free "$p" || die "port $p busy"; done
	rm -rf "$RUN"
	mkdir -p "$RUN" "$LOGS"

	printf '%s\n\n\n' "$TEST1_MNEMONIC" | gk add test1 -recover -insecure-password-stdin >/dev/null 2>&1
	# set-halt.sh calls a bare `gnokey maketx run ...` that prompts on a TTY.
	mkdir -p "$RUN/shim"
	cat >"$RUN/shim/gnokey" <<EOF
#!/usr/bin/env bash
if [ "\$1" = maketx ]; then
  sub=\$2; shift 2
  echo "" | GNOHOME="$KEYS" exec "$BIN/gnokey" maketx "\$sub" -insecure-password-stdin "\$@"
  exit \$?
fi
GNOHOME="$KEYS" exec "$BIN/gnokey" "\$@"
EOF
	chmod +x "$RUN/shim/gnokey"

	init_node
	"$BIN/gnoland-$OLD" start --data-dir "$A_DIR" --genesis "$GENESIS" --chainid "$CHAIN_ID" \
		--gnoroot-dir "$GNOROOT" --skip-genesis-sig-verification --log-level info --lazy \
		>>"$LOGS/nodeA-native.log" 2>&1 &
	echo $! >"$RUN/nodeA.pid"
	wait_height 2 300 || die "node A produces no blocks; see $LOGS/nodeA-native.log"

	cat >"$RUN/init_govdao.gno" <<EOF
package main

import dao "gno.land/r/gov/dao/init/v0"

func main(cur realm) {
	dao.InitWithUsers(cross(cur), "$TEST1_ADDR")
}
EOF
	tx run test1 "$RUN/init_govdao.gno" >"$LOGS/tx-init.log" 2>&1 || { cat "$LOGS/tx-init.log"; die "InitWithUsers failed"; }
	log "chain up (native $OLD), GovDAO = test1, height $(height)"
}

stop_native() { stop_pid nodeA "$BIN/gnoland-"; }

write_ledger() {
	"$TOOLS/testsign" ledger --out "$RUN/upgrades.json" --genesis "$GENESIS" --chain-id "$CHAIN_ID" \
		--version "$OLD" --image-digest "$(digest_of "$OLD")" --binary "$BIN/gnoland-$OLD" >/dev/null
	log "ledger: genesis release $OLD@$(digest_of "$OLD")"
}

# sup_start: node A under the supervisor, on the data dir chain_up made.
sup_start() {
	echo "-- supervisor start ${SUP_ARGS[*]:-} ----" >>"$SUPLOG"
	"$SUPERVISOR" run --ledger "$RUN/upgrades.json" --genesis "$GENESIS" \
		--data-dir "$SUP_DIR" --cache-dir "${CACHE_DIR:-$RUN/cache}" --registry "$REG" \
		--release-policy "$CA/policy.json" --poll-interval 1s --halt-confirm-after 10s \
		"${VC_ARGS[@]}" "${SUP_ARGS[@]}" -- --chainid "$CHAIN_ID" --skip-genesis-sig-verification --log-level info \
		>>"$SUPLOG" 2>&1 &
	SUP_PID=$!
	echo "$SUP_PID" >"$RUN/${SUP_PIDFILE:-supervisor}.pid"
	log "supervisor pid=$SUP_PID log=$SUPLOG"
}

sup_stop() { stop_pid supervisor "$SUPERVISOR"; }

sup_exit() { # sup_exit TIMEOUT -> sets SUP_CODE: the exit code, or "running"
	local i
	SUP_CODE=running
	for ((i = 0; i < $1; i++)); do
		if ! kill -0 "$SUP_PID" 2>/dev/null; then
			SUP_CODE=0
			wait "$SUP_PID" || SUP_CODE=$?
			return
		fi
		sleep 1
	done
}

# propose_halt H FLOOR: create the halt proposal (set-halt.sh, or by hand for
# an empty floor, which set-halt.sh refuses), vote YES, execute.
propose_halt() {
	local H=$1 floor=$2
	if [ -n "$floor" ]; then
		PATH="$RUN/shim:$PATH" GNOKEY_NAME=test1 CHAIN_ID="$CHAIN_ID" \
			REMOTE="127.0.0.1:$A_RPC" GAS_WANTED=100000000 GAS_FEE=10000000ugnot \
			"$GNOROOT/misc/govdao-scripts/set-halt.sh" "$H" "$floor" >"$LOGS/tx-set-halt.log" 2>&1 ||
			{ cat "$LOGS/tx-set-halt.log"; die "set-halt.sh failed"; }
	else
		# The realm accepts an empty floor: a pause, nodes restart on the
		# same release.
		cat >"$RUN/set_pause.gno" <<EOF
package main

import (
	"gno.land/r/gov/dao"
	"gno.land/r/sys/params"
)

func main(cur realm) {
	req := params.NewSetHaltRequest(cross(cur), $H, "")
	dao.MustCreateProposal(cross(cur), req)
}
EOF
		tx run test1 "$RUN/set_pause.gno" >"$LOGS/tx-set-halt.log" 2>&1 ||
			{ cat "$LOGS/tx-set-halt.log"; die "pause proposal failed"; }
	fi
	# InitWithUsers installs a fresh GovDAO instance, so this is proposal 0.
	tx call -pkgpath gno.land/r/gov/dao -func MustVoteOnProposalSimple -args 0 -args YES test1 \
		>"$LOGS/tx-vote.log" 2>&1 || { cat "$LOGS/tx-vote.log"; die "vote failed"; }
	tx call -pkgpath gno.land/r/gov/dao -func ExecuteProposal -args 0 test1 \
		>"$LOGS/tx-exec.log" 2>&1 || { cat "$LOGS/tx-exec.log"; die "execute failed"; }
	log "halt proposal executed at height $(height): halt_height=$(qparam node:p:halt_height) halt_min_version=$(qparam node:p:halt_min_version)"
}

# halted_at H SECONDS: the node reached H and has not moved for SECONDS.
halted_at() {
	wait_height "$1" $((HALT_OFFSET * 5 + 60)) || return 1
	local last="" same=0 h
	while [ $same -lt "$2" ]; do
		sleep 1
		h=$(height)
		if [ "$h" = "$last" ]; then same=$((same + 1)); else same=0; last=$h; fi
	done
	[ "$last" = "$1" ]
}

state() { "$SUPERVISOR" status --data-dir "$SUP_DIR" 2>&1 || true; }

pass() { log "PASS scenario $SCENARIO: $*"; }
fail() {
	show_log
	log "FAIL scenario $SCENARIO: $*"
	[ "${KEEP:-}" = 1 ] || cmd_down
	exit 1
}

# Common start: chain, ledger, supervisor on OLD, then the halt proposal.
# Prints H.
start_supervised_and_halt() { # FLOOR
	chain_up
	local h0
	h0=$(height)
	stop_native
	write_ledger
	sup_start
	wait_height $((h0 + 2)) 120 || fail "node A does not run under the supervisor"
	[ "$(node_version)" = "$OLD" ] || fail "node A runs $(node_version), not $OLD"
	H=$(($(height) + HALT_OFFSET))
	echo "$H" >"$RUN/halt_height"
	propose_halt "$H" "$1"
}

# A switch is complete: the node runs NEW past H+10, the state file records it.
check_switched() {
	wait_height $((H + 10)) 180 || fail "the chain did not pass H+10=$((H + 10)) (height $(height))"
	local v d
	v=$(node_version)
	[ "$v" = "$NEW" ] || fail "build_version is $v, not $NEW"
	d=$(digest_of "$NEW")
	state | grep -q "$d" || fail "the state file does not record $NEW@$d"
	log "node A at height $(height) on $v; state file:"
	state | sed 's/^/    /' >&2
}

# ---------------------------------------------------------------- scenarios
scenario_A() {
	sign "$NEW" --replace
	start_supervised_and_halt "$NEW"
	wait_log 'alert=halt-ready' $((HALT_OFFSET + 30)) || fail "no halt-ready"
	local hr
	hr=$(height)
	[ "$hr" -lt "$H" ] || fail "halt-ready only at height $hr, H=$H"
	log "halt-ready at height $hr < H=$H"
	wait_log 'alert=switch-done' $((HALT_OFFSET * 3 + 120)) || fail "no switch-done"
	check_switched
	pass "switched to $NEW at H=$H"
}

scenario_B() {
	start_supervised_and_halt ""
	wait_log 'alert=halt-pause' $((HALT_OFFSET * 3 + 60)) || fail "no halt-pause"
	[ "$(cat "$A_DIR/gnosupervisor.halt" 2>/dev/null)" = "$H" ] || fail "no halt marker at $H"
	halted_at "$H" 5 || fail "node A did not stay at H=$H (height $(height))"
	grep -qE 'alert=switching' "$SUPLOG" && fail "the supervisor switched at a pause"
	log "paused at H=$H, marker $(cat "$A_DIR/gnosupervisor.halt"), version $(node_version); state:"
	state | sed 's/^/    /' >&2
	sup_stop
	# Without the confirmation, a restart refuses to go on.
	sup_start
	sup_exit 60
	log "restart without --continue-after-halt: exit code $SUP_CODE: $(tail -1 "$SUPLOG" | cut -c1-200)"
	[ "$SUP_CODE" != running ] && [ "$SUP_CODE" != 0 ] || fail "the supervisor went on past the pause unconfirmed"
	SUP_ARGS=(--continue-after-halt "$H")
	sup_start
	wait_height $((H + 5)) 120 || fail "the chain did not resume after H=$H"
	[ "$(node_version)" = "$OLD" ] || fail "resumed on $(node_version), not $OLD"
	[ ! -e "$A_DIR/gnosupervisor.halt" ] || fail "the halt marker is still there"
	pass "pause at H=$H, resumed on $OLD at height $(height)"
}

scenario_C() {
	sign "$NEW" --replace
	chain_up
	# The proposal is made while the RPC still listens on TCP; the node then
	# runs under the supervisor with its RPC on a unix socket only.
	H=$(($(height) + HALT_OFFSET + 20))
	echo "$H" >"$RUN/halt_height"
	propose_halt "$H" "$NEW"
	stop_native
	"$BIN/gnoland-$OLD" config set --config-path "$A_DIR/config/config.toml" rpc.laddr "unix://$SOCK" >/dev/null
	write_ledger
	sup_start
	for _ in $(seq 60); do [ -S "$SOCK" ] && break; sleep 1; done
	[ -S "$SOCK" ] || fail "no RPC socket"
	halted_at "$H" 25 || fail "node A did not stop at H=$H (height $(height))"
	kill -0 "$SUP_PID" || fail "the supervisor exited"
	grep -qE 'alert=switching' "$SUPLOG" && fail "the supervisor switched without reading the params"
	log "node A halted at H=$H on $(node_version), supervisor still up; state:"
	state | sed 's/^/    /' >&2
	pass "no switch without readable params"
}

scenario_D() {
	sign "$NEW" --replace
	start_supervised_and_halt "$NEW"
	local pat='alert=switching' child=""
	[ "${KILL_AT:-child}" = idle ] && pat='idle at the scheduled halt'
	wait_log "$pat" $((HALT_OFFSET * 3 + 120)) || fail "never saw '$pat'"
	if [ "${KILL_AT:-child}" = child ]; then
		# Wait for the new child, so that only Pdeathsig can stop it.
		for _ in $(seq 100); do
			child=$(pgrep -P "$SUP_PID" | head -1 || true)
			[ -n "$child" ] && proc_is "$child" "$RUN/cache" && break
			child=""
			sleep 0.1
		done
	else
		child=$(pgrep -P "$SUP_PID" | head -1 || true)
	fi
	local cmdline=""
	[ -n "$child" ] && cmdline=$(tr '\0' ' ' <"/proc/$child/cmdline" | cut -c1-120)
	kill -KILL "$SUP_PID"
	log "SIGKILLed supervisor $SUP_PID at '$pat'; its child: ${child:-none} $cmdline"
	if [ -n "$child" ]; then
		local i
		for ((i = 0; i < 30; i++)); do kill -0 "$child" 2>/dev/null || break; sleep 1; done
		kill -0 "$child" 2>/dev/null && fail "gnoland $child survived the supervisor"
		log "gnoland $child exited ${i}s after the supervisor died"
	fi
	log "state after the kill:"
	state | sed 's/^/    /' >&2
	sup_start
	wait_log 'alert=switch-done' 180 || fail "no switch-done after the restart"
	check_switched
	pass "switch completed by the restarted supervisor"
}

scenario_E() {
	sign "$NEW" --identity-subject "$WRONG_SUBJECT" --replace
	start_supervised_and_halt "$NEW"
	wait_log 'alert=halt-not-ready' $((HALT_OFFSET + 30)) || fail "no halt-not-ready"
	log "halt-not-ready at height $(height) < H=$H"
	wait_log 'idle at the scheduled halt' $((HALT_OFFSET * 3 + 60)) || fail "the node did not halt at H=$H"
	sleep 20
	grep -qE 'alert=switching' "$SUPLOG" && fail "switched on a wrongly signed release"
	grep -qE 'alert=halt-not-ready.*stays stopped' "$SUPLOG" || fail "no halt-not-ready at the halt"
	[ -z "$(height)" ] || fail "node A answers at height $(height): it should be stopped at H"
	log "stopped at H=$H for 20s with a wrong signature only, no switch"
	sign "$NEW"
	wait_log 'alert=switch-done' 240 || fail "no switch after the correct signature"
	check_switched
	pass "refused the wrong identity, switched once correctly signed"
}

# ---------------------------------------------------------------- heal (F..K)
HEAL_ARGS=(--heal --stuck-after 1m)

scenario_F() {
	sign "$NEW" --replace
	# A is the only validator: --role validator, which heal requires to have a
	# trusted peer (an ID nobody uses: A has no peer at all).
	SUP_ARGS=("${HEAL_ARGS[@]}" --role validator --trusted-peers "$TEST1_ADDR" --halt-confirm-after 3m)
	start_supervised_and_halt "$NEW"
	wait_log 'heal does not act|alert=halt-unknown|alert=role-mismatch' $((HALT_OFFSET * 3 + 240)) ||
		fail "heal never looked at the node at the halt"
	grep -E 'heal does not act|alert=halt-unknown|alert=role-mismatch' "$SUPLOG" | head -1 | cut -c1-400 >&2
	grep -qE 'alert=(halt-unknown|role-mismatch)' "$SUPLOG" && fail "heal held back for the wrong reason"
	grep -E 'heal does not act' "$SUPLOG" | head -1 | grep -qE 'why="[^"]*(halt is pending|schedule a halt)' ||
		fail "the guard line does not name the halt"
	wait_log 'alert=switch-done' 600 || fail "no switch-done"
	grep -qE 'alert=heal-restart' "$SUPLOG" && fail "heal restarted the node at the voted halt"
	check_switched
	pass "heal held back at H=$H, switched to $NEW"
}

n_status() { curl -fsS --max-time 2 "http://127.0.0.1:$N_RPC/status" 2>/dev/null; }
n_height() { n_status | jq -r '.result.sync_info.latest_block_height' 2>/dev/null || true; }
n_catching_up() { n_status | jq -r '.result.sync_info.catching_up' 2>/dev/null || true; }

a_start() { # A, native, on the chain chain_up made
	"$BIN/gnoland-$OLD" start --data-dir "$A_DIR" --genesis "$GENESIS" --chainid "$CHAIN_ID" \
		--gnoroot-dir "$GNOROOT" --skip-genesis-sig-verification --log-level info \
		>>"$LOGS/nodeA-native.log" 2>&1 &
	echo $! >"$RUN/nodeA.pid"
	wait_height 1 120 || die "node A does not answer"
}

proxy_start() { # N reaches A's p2p port through it
	python3 -I "$SCRIPTS/devnet-proxy.py" "$PROXY_PORT" "127.0.0.1:$A_P2P" "$FREEZE" >>"$LOGS/proxy.log" 2>&1 &
	echo $! >"$RUN/proxy.pid"
	for _ in $(seq 50); do port_free "$PROXY_PORT" || return 0; sleep 0.1; done
	die "the proxy does not listen"
}

# n_up: chain, A native, N under the supervisor, synced with A. Extra
# supervisor flags in $@.
n_up() {
	for p in "$N_RPC" "$N_P2P" "$PROXY_PORT"; do port_free "$p" || die "port $p busy"; done
	chain_up
	[ -z "${A_CONFIG:-}" ] || {
		stop_native
		"$BIN/gnoland-$OLD" config set --config-path "$A_DIR/config/config.toml" $A_CONFIG >/dev/null
		a_start
	}
	write_ledger
	proxy_start
	local g="$BIN/gnoland-$OLD" c=(--config-path "$N_DIR/config/config.toml") aid
	aid=$("$g" secrets get node_id.id --data-dir "$A_DIR/secrets" | tr -d '"')
	mkdir -p "$N_DIR"
	"$g" config init "${c[@]}" >/dev/null
	"$g" secrets init --data-dir "$N_DIR/secrets" >/dev/null
	"$g" config set "${c[@]}" rpc.laddr "tcp://127.0.0.1:$N_RPC" >/dev/null
	"$g" config set "${c[@]}" p2p.laddr "tcp://127.0.0.1:$N_P2P" >/dev/null
	"$g" config set "${c[@]}" p2p.pex false >/dev/null
	"$g" config set "${c[@]}" p2p.persistent_peers "$aid@127.0.0.1:$PROXY_PORT" >/dev/null
	"$g" config set "${c[@]}" consensus.timeout_commit 1s >/dev/null
	SUP_DIR="$N_DIR"
	SUP_ARGS=(--role sentry "${HEAL_ARGS[@]}" "$@")
	sup_start
	local i
	for ((i = 0; i < 180; i++)); do
		[ "$(n_catching_up)" = false ] && [ -n "$(n_height)" ] && [ "$(n_height)" -ge $(($(height) - 1)) ] && break
		sleep 1
	done
	[ "$i" -lt 180 ] || fail "N did not sync with A (N $(n_height), A $(height))"
	log "N synced at $(n_height) (A $(height)), trusted peer A=$aid through the proxy"
}

n_child() { # the gnoland the supervisor runs
	local c
	for c in $(pgrep -P "$SUP_PID" 2>/dev/null); do proc_is "$c" "$RUN/cache/" && echo "$c" && return; done
}

no_restart_for() { # no_restart_for SECONDS
	local i
	for ((i = 0; i < $1; i++)); do
		grep -qE 'alert=heal-restart' "$SUPLOG" && fail "heal restarted N"
		sleep 1
	done
}

n_back() { # N commits again, at A's height
	local i
	for ((i = 0; i < 240; i++)); do
		[ -n "$(n_height)" ] && [ "$(n_height)" -ge $(($(height) - 1)) ] && return 0
		sleep 1
	done
	fail "N is not back at A's height (N $(n_height), A $(height))"
}

scenario_G() {
	A_CONFIG="consensus.create_empty_blocks false" n_up
	local h
	wait_log 'alert=network-stall' 180 || fail "no network-stall"
	grep -E 'alert=network-stall' "$SUPLOG" | head -1 | cut -c1-400 >&2
	h=$(n_height)
	no_restart_for 60
	[ "$(n_height)" = "$h" ] || fail "the chain moved ($h -> $(n_height)): no stall"
	tx send -send 1ugnot -to "$TEST1_ADDR" test1 >"$LOGS/tx-resume.log" 2>&1 || true
	for _ in $(seq 60); do [ "$(n_height)" -gt "$h" ] && break; sleep 1; done
	[ "$(n_height)" -gt "$h" ] || fail "no block after a tx (N $(n_height))"
	grep -qE 'alert=heal-restart' "$SUPLOG" && fail "heal restarted N"
	pass "network-stall alerted at $h, no restart; a tx moved the chain to $(n_height)"
}

# freeze_until_restart: hold N's bytes to A until heal restarts N.
freeze_until_restart() {
	local h
	h=$(n_height)
	touch "$FREEZE"
	log "proxy holds N->A from N height $h (A $(height))"
	wait_log 'alert=heal-restart' 400 || fail "no heal-restart (N $(n_height), A $(height))"
	FROZEN_AT=$h
}

scenario_H() {
	n_up
	freeze_until_restart
	grep -E 'alert=heal-restart|heal does not act|alert=node-stuck' "$SUPLOG" | head -3 | cut -c1-400 >&2
	rm -f "$FREEZE"
	n_back
	state | sed 's/^/    /' >&2
	state | jq -e '.heal.restarts | length == 1' >/dev/null || fail "the state file does not record one restart"
	state | jq -e '.heal_budget_left == 2' >/dev/null || fail "heal_budget_left is not 2"
	pass "N stuck at $FROZEN_AT with A ahead: $(grep -m1 'alert=heal-restart' "$SUPLOG" | grep -oE 'condition=[a-z-]+') restart, back at $(n_height)"
}

scenario_I() {
	n_up
	local child
	child=$(n_child)
	[ -n "$child" ] || fail "no gnoland child"
	kill -STOP "$child"
	log "SIGSTOP gnoland $child at N height $(n_height)"
	wait_log 'alert=halt-unknown' 180 || { kill -CONT "$child"; fail "no halt-unknown"; }
	grep -E 'alert=halt-unknown' "$SUPLOG" | head -1 | cut -c1-400 >&2
	grep -E 'alert=halt-unknown' "$SUPLOG" | head -1 | grep -q 'condition=rpc-hung' || { kill -CONT "$child"; fail "not rpc-hung"; }
	no_restart_for 60
	kill -CONT "$child"
	log "SIGCONT gnoland $child"
	n_back
	[ "$(n_child)" = "$child" ] || fail "N's gnoland was replaced"
	pass "rpc-hung alerted, the same gnoland $child runs on at $(n_height)"
}

scenario_J() {
	n_up --max-restarts-per-hour 3
	# Kill N's gnoland 3 s after each start, until the supervisor exits. The
	# killer's argv[0] names it (KILLER), so stop_pid matches only it.
	(
		exec -a "$KILLER" bash -c '
			while kill -0 "$1" 2>/dev/null; do
				for c in $(pgrep -P "$1"); do
					tr "\0" " " <"/proc/$c/cmdline" 2>/dev/null | grep -q "^$2" || continue
					sleep 3 && kill -KILL "$c" 2>/dev/null && echo "killed $c" >>"$3"
				done
				sleep 0.2
			done' killer "$SUP_PID" "$RUN/cache/" "$LOGS/killer.log"
	) &
	echo $! >"$RUN/killer.pid"
	sup_exit 300
	stop_pid killer "$KILLER"
	log "supervisor exit code $SUP_CODE; kills: $(wc -l <"$LOGS/killer.log")"
	grep -E 'alert=crash-loop' "$SUPLOG" | head -1 | cut -c1-400 >&2
	[ "$SUP_CODE" = 3 ] || fail "exit code $SUP_CODE, not 3"
	state | jq -e '.stopped.reason == "crash-loop" and (.heal.restarts | length == 3)' >/dev/null ||
		{ state >&2; fail "state is not crash-loop with 3 restarts"; }
	local starts
	starts=$(grep -c 'starting gnoland' "$SUPLOG")
	sup_start
	sup_exit 30
	[ "$SUP_CODE" = 3 ] || fail "a restarted supervisor exited $SUP_CODE, not 3"
	[ "$(grep -c 'starting gnoland' "$SUPLOG")" = "$starts" ] || fail "a stopped supervisor started gnoland"
	"$SUPERVISOR" resume --data-dir "$N_DIR" >&2
	sup_start
	n_back
	pass "3 restarts then crash-loop (exit 3), kept across a restart, lifted by resume; N at $(n_height)"
}

scenario_K() {
	n_up
	local child
	child=$(n_child)
	freeze_until_restart
	kill -KILL "$SUP_PID"
	log "SIGKILLed the supervisor $SUP_PID at heal-restart; gnoland was $child"
	local i
	for ((i = 0; i < 30; i++)); do [ -z "$(pgrep -f "$RUN/cache/" || true)" ] && break; sleep 1; done
	[ -z "$(pgrep -f "$RUN/cache/" || true)" ] || fail "a gnoland of N survived the supervisor"
	rm -f "$FREEZE"
	state | jq -e '.heal.restarts | length == 1' >/dev/null || { state >&2; fail "the restart was not kept"; }
	sup_start
	n_back
	state | jq -e '.heal_budget_left == 2' >/dev/null || { state >&2; fail "heal_budget_left is not 2"; }
	pass "no gnoland survived the kill, the restart stayed counted, a new supervisor runs N at $(n_height)"
}


# ---------------------------------------------------------------- restore
RESTORE_ARGS=(--snapshot-source "http://127.0.0.1:$SNAP_PORT" --restore-after 1m
	--restore-confirm-after 5m --min-free-after-restore 1GiB)

snap_start() {
	port_free "$SNAP_PORT" || die "port $SNAP_PORT busy"
	mkdir -p "$SNAP_DIR/snapshots"
	python3 -I "$SCRIPTS/devnet-snapserver.py" "$SNAP_PORT" "$SNAP_DIR" "$SNAP_SLOW" >>"$LOGS/snapserver.log" 2>&1 &
	echo $! >"$RUN/snapserver.pid"
	for _ in $(seq 50); do port_free "$SNAP_PORT" || return 0; sleep 0.1; done
	die "the snapshot server does not listen"
}

# make_snapshot [SHA256]: publish A's db, taken with A stopped, as
# snapshots.gno.land does; SHA256, when given, replaces the real checksum in
# the index and the .sha256 file.
make_snapshot() {
	local h ts name f sum size
	stop_native
	h=$("$TOOLS/testsign" dbheight --data-dir "$A_DIR")
	ts=$(date -u +%Y%m%dT%H%M%SZ)
	name="${CHAIN_ID}_${h}_${ts}.tar.zst"
	f="$SNAP_DIR/snapshots/$name"
	mkdir -p "$SNAP_DIR/snapshots"
	tar -C "$A_DIR" -cf - db | zstd -q -o "$f"
	a_start
	sum=${1:-$(sha256sum "$f" | cut -d' ' -f1)}
	size=$(stat -c %s "$f")
	echo "$sum  $name" >"$f.sha256"
	jq -n --arg chain "$CHAIN_ID" --arg file "snapshots/$name" --argjson h "$h" --arg t "$(date -u +%FT%TZ)" \
		--argjson size "$size" --arg sum "$sum" \
		'{chain_id: $chain, updated: $t, snapshots: [{file: $file, height: $h, time: $t, size: $size, sha256: $sum}]}' \
		>"$SNAP_DIR/index.json"
	SNAP_HEIGHT=$h
	log "snapshot $name: height $h, $size bytes"
}

# secrets_sum: N's keys and config, which a restore must never touch.
secrets_sum() { (cd "$N_DIR" && sha256sum secrets/* config/config.toml); }
secrets_keep() { secrets_sum >"$RUN/secrets.sum"; }
secrets_same() { (cd "$N_DIR" && sha256sum --quiet -c "$RUN/secrets.sum") || fail "secrets/ or config/ changed"; }

# db_untouched: no restore left anything beside N's db.
db_untouched() {
	compgen -G "$N_DIR/db.bak-*" >/dev/null && fail "a backup of db/ exists: db/ was moved"
	[ -e "$N_DIR/db.new" ] && fail "db.new is left"
	[ -e "$N_DIR/gnosupervisor-snapshot" ] && fail "the download is left"
	return 0
}

# restore_up [SUPERVISOR FLAGS]: the chain, A, N under the supervisor with
# the restore flags, the snapshot server; N's secrets recorded.
restore_up() {
	n_up "${RESTORE_ARGS[@]}" "$@"
	snap_start
	secrets_keep
}

late_freeze() {
	echo late >"$FREEZE"
	log "proxy holds N->A past each connection's handshake, from N height $(n_height) (A $(height))"
}

restored() { # restored: the restore ended done; N is back at A's height
	state | jq -e '.last_restore.result == "done"' >/dev/null || { state >&2; fail "last_restore is not done"; }
	compgen -G "$N_DIR/db.bak-*" >/dev/null || fail "no backup of the old db"
	[ -e "$N_DIR/db.new" ] && fail "db.new is left"
	[ -e "$N_DIR/gnosupervisor-snapshot" ] && fail "the download is left"
	n_back
	secrets_same
}

scenario_L() {
	restore_up --snapshot-restore
	late_freeze
	make_snapshot
	wait_log 'alert=heal-restart' 300 || fail "no heal-restart"
	wait_log 'alert=heal-restore-swapped' 400 || fail "no heal-restore-swapped"
	rm -f "$FREEZE"
	wait_log 'alert=heal-restore-done' 330 || fail "no heal-restore-done"
	grep -E 'alert=heal-restore-(started|verified|swapped|done)' "$SUPLOG" | cut -c1-300 >&2
	restored
	pass "restored from the snapshot at $SNAP_HEIGHT, N back at $(n_height); secrets unchanged"
}

scenario_M() {
	restore_up --snapshot-restore
	late_freeze
	make_snapshot "$(printf '%064d' 0)"
	wait_log 'alert=heal-restore-refused' 400 || fail "no heal-restore-refused"
	grep -E 'alert=heal-restore-refused' "$SUPLOG" | head -1 | cut -c1-300 >&2
	grep -E 'alert=heal-restore-refused' "$SUPLOG" | head -1 | grep -q 'does not match' || fail "refused for another reason"
	db_untouched
	wait_log 'alert=heal-exhausted' 120 || fail "no heal-exhausted once the budget is spent"
	grep -qE 'alert=heal-restore-swapped' "$SUPLOG" && fail "a restore swapped"
	db_untouched
	rm -f "$FREEZE"
	secrets_same
	pass "bad sha256 refused, db untouched, then heal-exhausted; secrets unchanged"
}

scenario_N() {
	restore_up --snapshot-restore --min-free-after-restore 100000GiB
	late_freeze
	make_snapshot
	wait_log 'alert=heal-restore-refused' 400 || fail "no heal-restore-refused"
	grep -E 'alert=heal-restore-refused' "$SUPLOG" | head -1 | grep -q 'not enough free space' || fail "refused for another reason"
	db_untouched
	rm -f "$FREEZE"
	secrets_same
	pass "refused for free space, db untouched; secrets unchanged"
}

wait_step() { # wait_step STEP TIMEOUT: the state file shows the restore in STEP
	local i
	for ((i = 0; i < $2; i++)); do
		[ "$(state | jq -r '.restoring.step // empty' 2>/dev/null)" = "$1" ] && return 0
		sleep 1
	done
	return 1
}

no_gnoland_left() {
	local i
	for ((i = 0; i < 30; i++)); do [ -z "$(pgrep -f "$RUN/cache/" || true)" ] && return 0; sleep 1; done
	fail "a gnoland of N survived the supervisor"
}

scenario_O() {
	restore_up --snapshot-restore --max-restores-per-day 2
	late_freeze
	make_snapshot
	touch "$SNAP_SLOW"
	wait_step download 400 || fail "the restore never reached its download"
	kill -KILL "$SUP_PID"
	log "SIGKILLed the supervisor $SUP_PID in step download"
	no_gnoland_left
	rm -f "$SNAP_SLOW"
	sup_start
	wait_log 'alert=heal-restore-failed' 60 || fail "no heal-restore-failed on resume"
	state | jq -e '.last_restore.result == "failed" and (.last_restore.detail | test("before the swap"))' >/dev/null ||
		{ state >&2; fail "the resume did not drop the restore"; }
	db_untouched
	log "resume dropped the restore; N runs on its old db at $(n_height)"
	# Second restore (the budget allows two): kill right after the swap.
	wait_log 'alert=heal-restore-swapped' 400 || fail "no heal-restore-swapped"
	kill -KILL "$SUP_PID"
	log "SIGKILLed the supervisor $SUP_PID after the swap"
	no_gnoland_left
	state | jq -e '.restoring.step == "confirm"' >/dev/null || { state >&2; fail "not in step confirm after the swap"; }
	rm -f "$FREEZE"
	sup_start
	wait_log 'alert=heal-restore-done' 330 || fail "no heal-restore-done after the resume"
	restored
	pass "killed in download: dropped, db untouched; killed after the swap: confirmed on resume; secrets unchanged"
}

scenario_P() {
	local out
	out=$("$SUPERVISOR" run --ledger x --heal --role validator --snapshot-restore 2>&1 || true)
	grep -q 'a validator is never restored automatically' <<<"$out" || die "--snapshot-restore accepted on a validator: $out"
	restore_up --role validator
	late_freeze
	make_snapshot
	wait_log 'alert=heal-restart' 300 || fail "no heal-restart"
	wait_log 'alert=heal-restore-proposed' 300 || fail "no heal-restore-proposed"
	grep -E 'alert=heal-restore-proposed' "$SUPLOG" | head -1 | cut -c1-400 >&2
	local i
	for ((i = 0; i < 90; i++)); do
		grep -qE 'alert=heal-restore-started' "$SUPLOG" && fail "heal restored a validator by itself"
		sleep 1
	done
	db_untouched
	# A held N loses A at A's pong timeout and reconnects: a request read
	# while A is gone is refused (no trusted peer height); ask again then.
	local attempt code
	for attempt in 1 2 3 4 5; do
		"$SUPERVISOR" restore --data-dir "$N_DIR" --poll 2s >"$LOGS/restore-cli.log" 2>&1 &
		local cli=$!
		while kill -0 "$cli" 2>/dev/null && ! grep -qE 'alert=heal-restore-swapped' "$SUPLOG"; do sleep 1; done
		grep -qE 'alert=heal-restore-swapped' "$SUPLOG" && break
		code=0
		wait "$cli" || code=$?
		tail -1 "$LOGS/restore-cli.log" >&2
		grep -q 'no trusted peer reports its height' "$LOGS/restore-cli.log" || fail "gnosupervisor restore exited $code"
		log "attempt $attempt refused while A was disconnected; asking again"
		sleep 5
	done
	grep -qE 'alert=heal-restore-swapped' "$SUPLOG" || fail "no heal-restore-swapped after gnosupervisor restore"
	rm -f "$FREEZE"
	code=0
	wait "$cli" || code=$?
	tail -3 "$LOGS/restore-cli.log" >&2
	[ "$code" = 0 ] || fail "gnosupervisor restore exited $code"
	state | jq -e '.last_restore.operator == true' >/dev/null || fail "last_restore is not the operator's"
	restored
	pass "validator: proposal only, then gnosupervisor restore done; secrets unchanged"
}

scenario_Q() {
	sign "$NEW" --replace
	restore_up --role validator
	make_snapshot
	n_back
	H=$(($(height) + HALT_OFFSET))
	propose_halt "$H" "$NEW"
	wait_log 'alert=halt-scheduled' 120 || fail "no halt-scheduled"
	local code=0
	"$SUPERVISOR" restore --data-dir "$N_DIR" --poll 2s >"$LOGS/restore-cli.log" 2>&1 || code=$?
	tail -2 "$LOGS/restore-cli.log" >&2
	[ "$code" != 0 ] || fail "gnosupervisor restore succeeded during a halt"
	state | jq -e '.last_restore.result == "refused" and (.last_restore.detail | test("halt guard"))' >/dev/null ||
		{ state >&2; fail "not refused by the halt guard"; }
	db_untouched
	secrets_same
	pass "restore refused while the halt at $H is pending; db untouched; secrets unchanged"
}

# ---------------------------------------------------------------- rolling patches (R..U)
# The shortest timings the supervisor takes: a fetch a minute, no delay, a
# window all day. A, the only validator, waits for no sentry.
# A validator's patch waits until a trusted peer works at its height: W, a
# native full node on OLD peered with A, is that peer (patch_sup).
PATCH_ARGS=(--role validator --auto-patch --patch-ledger-url "http://127.0.0.1:$LEDGER_PORT/upgrades.json"
	--patch-check-interval 1m --patch-delay 0 --patch-window 00:00-00:00)

ledger_server_start() {
	port_free "$LEDGER_PORT" || die "port $LEDGER_PORT busy"
	mkdir -p "$LEDGER_WWW"
	python3 -I -m http.server --bind 127.0.0.1 --directory "$LEDGER_WWW" "$LEDGER_PORT" >>"$LOGS/ledgerserver.log" 2>&1 &
	echo $! >"$RUN/ledgerserver.pid"
	for _ in $(seq 50); do port_free "$LEDGER_PORT" || return 0; sleep 0.1; done
	die "the ledger server does not listen"
}

# serve_ledger [VERSION...]: the ledger the server serves: write_ledger's
# genesis entry (its digest replaced by GENESIS_DIGEST when set), then one
# rolling entry per VERSION, at the digest the registry serves for it.
serve_ledger() {
	local args=() v
	for v in "$@"; do args+=(--rolling "$v@$(digest_of "$v")"); done
	"$TOOLS/testsign" ledger --out "$LEDGER_WWW/upgrades.json.tmp" --genesis "$GENESIS" --chain-id "$CHAIN_ID" \
		--version "$OLD" --image-digest "${GENESIS_DIGEST:-$(digest_of "$OLD")}" --binary "$BIN/gnoland-$OLD" \
		"${args[@]}" >/dev/null
	# A rename: a fetch never reads half a ledger.
	mv "$LEDGER_WWW/upgrades.json.tmp" "$LEDGER_WWW/upgrades.json"
	log "ledger served: $OLD@${GENESIS_DIGEST:-$(digest_of "$OLD")}${*:+, then rolling $*}"
}

# witness_start: W, a native full node on OLD with A as its persistent
# peer, on its own ports.
witness_start() {
	for p in "$W_RPC" "$W_P2P"; do port_free "$p" || die "port $p busy"; done
	local g="$BIN/gnoland-$OLD" c=(--config-path "$W_DIR/config/config.toml") aid
	aid=$("$g" secrets get node_id.id --data-dir "$A_DIR/secrets" | tr -d '"')
	mkdir -p "$W_DIR"
	"$g" config init "${c[@]}" >/dev/null
	"$g" secrets init --data-dir "$W_DIR/secrets" >/dev/null
	"$g" config set "${c[@]}" rpc.laddr "tcp://127.0.0.1:$W_RPC" >/dev/null
	"$g" config set "${c[@]}" p2p.laddr "tcp://127.0.0.1:$W_P2P" >/dev/null
	"$g" config set "${c[@]}" p2p.pex false >/dev/null
	"$g" config set "${c[@]}" p2p.persistent_peers "$aid@127.0.0.1:$A_P2P" >/dev/null
	"$g" start --data-dir "$W_DIR" --genesis "$GENESIS" --chainid "$CHAIN_ID" \
		--gnoroot-dir "$GNOROOT" --skip-genesis-sig-verification --log-level info \
		>>"$LOGS/nodeW-native.log" 2>&1 &
	echo $! >"$RUN/nodeW.pid"
}

witness_id() { "$BIN/gnoland-$OLD" secrets get node_id.id --data-dir "$W_DIR/secrets" | tr -d '"'; }

# patch_up: a fresh chain, A stopped, W up, the ledger server up (serving
# nothing yet).
patch_up() {
	chain_up
	H0=$(height)
	stop_native
	write_ledger
	witness_start
	ledger_server_start
}

# patch_sup VERSION: A under the supervisor with --auto-patch, running VERSION.
patch_sup() {
	SUP_ARGS=("${PATCH_ARGS[@]}" --trusted-peers "$(witness_id)")
	sup_start
	wait_height $((H0 + 2)) 120 || fail "node A does not run under the supervisor"
	[ "$(node_version)" = "$1" ] || fail "node A runs $(node_version), not $1"
}

alert_line() { grep -E "alert=$1" "$SUPLOG" | head -1 | sed -E 's/^time=[^ ]+ //' | cut -c1-400; }

no_patch_restart_for() { # no_patch_restart_for SECONDS VERSION: A keeps running VERSION
	local i starts
	# A restart of gnoland for any reason, not only the patch's alert.
	starts=$(grep -c 'starting gnoland' "$SUPLOG")
	for ((i = 0; i < $1; i++)); do
		grep -qE 'alert=patch-applying' "$SUPLOG" && fail "the supervisor restarted A on a patch"
		[ "$(grep -c 'starting gnoland' "$SUPLOG")" = "$starts" ] || fail "the supervisor restarted A"
		sleep 1
	done
	kill -0 "$SUP_PID" 2>/dev/null || fail "the supervisor exited"
	[ "$(node_version)" = "$2" ] || fail "node A runs $(node_version), not $2"
}

scenario_R() {
	sign "$P1" --replace
	patch_up
	serve_ledger "$P1"
	patch_sup "$OLD"
	local a n prev=0
	for a in patch-available patch-ready patch-applying patch-applied; do
		wait_log "alert=$a " 240 || fail "no $a"
		n=$(grep -nE "alert=$a " "$SUPLOG" | head -1 | cut -d: -f1)
		[ "$n" -gt "$prev" ] || fail "$a came before the step it follows"
		prev=$n
		alert_line "$a " >&2
	done
	[ "$(node_version)" = "$P1" ] || fail "build_version is $(node_version), not $P1"
	local h
	h=$(height)
	wait_height $((h + 3)) 60 || fail "A does not commit on $P1"
	[ -f "$A_DIR/gnosupervisor.ledger.json" ] || fail "no stored ledger"
	state | jq -e --arg v "$P1" '.patch.last_fetch_result == "accepted" and ([.. | strings] | any(contains($v)))' >/dev/null ||
		{ state >&2; fail "the state file does not record $P1"; }
	pass "patch $P1 applied from $OLD: available, ready, applying, applied; build_version $P1 at height $(height)"
}

scenario_S() {
	sign "$P1" --replace
	sign "$P3" --identity-subject "$WRONG_SUBJECT" --replace
	patch_up
	serve_ledger "$P1" "$P3"
	patch_sup "$OLD"
	wait_log "alert=patch-refused version=$P3 " 240 || fail "no patch-refused for $P3"
	alert_line "patch-refused " >&2
	alert_line "patch-refused " | grep -q 'reason=prepare' || fail "$P3 refused for another reason"
	# Past the next fetch: the refusal holds, nothing restarts A.
	no_patch_restart_for 75 "$OLD"
	grep -qE 'alert=patch-ready' "$SUPLOG" && fail "a patch became ready"
	pass "wrongly signed $P3 refused (prepare), A stays on $OLD"
}

scenario_T() {
	sign "$P2" --replace
	sign "$P1" --replace
	patch_up
	# A, stopped, is recorded as running P2 from its next block.
	"$SUPERVISOR" init --ledger "$RUN/upgrades.json" --genesis "$GENESIS" --data-dir "$A_DIR" \
		--cache-dir "$RUN/cache" --registry "$REG" --release-policy "$CA/policy.json" "${VC_ARGS[@]}" \
		--version "$P2@$(digest_of "$P2")" >"$LOGS/init.log" 2>&1 || { cat "$LOGS/init.log" >&2; die "gnosupervisor init refused $P2"; }
	tail -1 "$LOGS/init.log" >&2
	serve_ledger "$P1"
	patch_sup "$P2"
	# A runs the range init recorded, which the ledger does not know: the
	# rolling patch of OLD's range is no candidate for it (the downgrade
	# refusal, for an init at a halt the ledger records, is a unit test).
	local i
	for ((i = 0; i < 150; i++)); do
		[ "$(grep -c 'GET /upgrades.json' "$LOGS/ledgerserver.log")" -ge 2 ] && break
		sleep 1
	done
	[ "$i" -lt 150 ] || fail "the supervisor did not fetch the ledger twice"
	no_patch_restart_for 3 "$P2"
	state | jq -e '.patch.last_fetch_result == "accepted" and .patch.state == "none"' >/dev/null ||
		{ state >&2; fail "the ledger was not accepted, or a patch is tracked"; }
	grep -qE 'alert=patch-(available|refused|ready)' "$SUPLOG" && fail "$P1 was taken as a candidate below $P2"
	log "two fetches with rolling $P1 accepted: no candidate, A on $P2"
	# OLD's digest changed: a known fact of the history.
	GENESIS_DIGEST=$(digest_of "$P3") serve_ledger "$P1"
	wait_log 'alert=patch-source-refused ' 150 || fail "no patch-source-refused"
	alert_line "patch-source-refused " >&2
	alert_line "patch-source-refused " | grep -q 'reason=history' || fail "the ledger was refused for another reason"
	local h
	h=$(height)
	no_patch_restart_for 5 "$P2"
	wait_height $((h + 3)) 60 || fail "A does not commit after the refusal"
	state | jq -e '.patch.last_fetch_result | startswith("refused")' >/dev/null || { state >&2; fail "last fetch not recorded as refused"; }
	pass "$P1 no candidate on the init range of $P2, no restart; changed $OLD digest refused (history), A on $P2, supervisor running"
}

scenario_U() {
	sign "$NEW" --replace
	sign "$P1" --replace
	patch_up
	serve_ledger
	patch_sup "$OLD"
	# Far enough above the tip, at a block a second, for the fetch, the
	# preparation and the checks below (up to 350 s) to come first.
	H=$(($(height) + 600))
	echo "$H" >"$RUN/halt_height"
	propose_halt "$H" "$NEW"
	wait_log 'alert=halt-scheduled' 120 || fail "no halt-scheduled"
	serve_ledger "$P1"
	wait_log 'alert=patch-deferred .*reason=halt-scheduled' 200 || fail "no patch-deferred halt-scheduled"
	alert_line "patch-deferred " >&2
	no_patch_restart_for 30 "$OLD"
	[ "$(height)" -lt "$H" ] || fail "the chain reached H=$H before the check"
	pass "$P1 deferred (halt-scheduled) with the halt at $H pending, no restart, A on $OLD at $(height)"
}

# ---------------------------------------------------------------- a validator after its sentry (V..X)
A_SUP_LOG="$LOGS/supervisor-a.log"

# v_up: N under its supervisor (sentry, prepare-only), synced with A; then A
# under its own supervisor: validator, waiting for N at a live halt. Then
# the halt proposal. N's supervisor is SUP_PID, A's A_SUP_PID.
v_up() {
	sign "$NEW" --replace
	n_up --prepare-only
	N_SUP_PID=$SUP_PID
	local h0
	h0=$(height)
	stop_native
	(
		SUP_DIR="$A_DIR" SUPLOG="$A_SUP_LOG" CACHE_DIR="$RUN/cache-a" SUP_PIDFILE=supervisor-a
		SUP_ARGS=(--role validator --switch-after "http://127.0.0.1:$N_RPC" --switch-wait "$1")
		sup_start
	)
	A_SUP_PID=$(cat "$RUN/supervisor-a.pid")
	SUP_PID=$N_SUP_PID
	wait_height $((h0 + 2)) 120 || fail "node A does not run under its supervisor"
	H=$(($(height) + HALT_OFFSET))
	echo "$H" >"$RUN/halt_height"
	propose_halt "$H" "$NEW"
	wait_log 'alert=halt-ready-manual' $((HALT_OFFSET * 3 + 120)) || fail "N: no halt-ready-manual"
	a_wait_log 'alert=switch-waiting-sentries' 120 || fail "A: no switch-waiting-sentries"
	a_alert switch-waiting-sentries >&2
}

a_wait_log() { SUPLOG="$A_SUP_LOG" SUP_PID="$A_SUP_PID" wait_log "$@"; }
a_alert() { SUPLOG="$A_SUP_LOG" alert_line "$1"; }
log_time() { { grep -E "$2" "$1" || true; } | head -1 | sed -E 's/^time=([^ ]+) .*/\1/'; } # log_time LOG ERE

# The chain passed H+10 with A and N on NEW.
v_switched() {
	wait_height $((H + 10)) 180 || fail "the chain did not pass H+10=$((H + 10)) (height $(height))"
	[ "$(node_version)" = "$NEW" ] || fail "A runs $(node_version), not $NEW"
	local nv
	nv=$(n_status | jq -r '.result.build_version')
	[ "$nv" = "$NEW" ] || fail "N runs $nv, not $NEW"
}

scenario_V() {
	v_up 10m
	sleep 20
	grep -qE 'alert=switching' "$A_SUP_LOG" && fail "A switched while N is stopped at the halt"
	sup_exit 30
	[ "$SUP_CODE" = 3 ] || fail "N's supervisor: exit $SUP_CODE, want 3 (prepare-only stop)"
	"$SUPERVISOR" switch --data-dir "$N_DIR" >>"$LOGS/switch-cli.log" 2>&1 || fail "gnosupervisor switch on N failed"
	SUP_DIR="$N_DIR"
	SUP_ARGS=(--role sentry --prepare-only)
	sup_start
	wait_log 'alert=switch-started' 120 || fail "N: no switch-started"
	# catching_up is true here: N's only peer, A, is stopped at the halt.
	log "N on $(n_status | jq -r '.result.build_version') at $(n_height), catching_up=$(n_catching_up)"
	a_wait_log 'alert=switching' 120 || fail "A did not switch once N ran $NEW"
	local tn ta
	tn=$(log_time "$SUPLOG" "msg=\"starting gnoland\" .*version=$NEW ")
	ta=$(log_time "$A_SUP_LOG" 'alert=switching')
	[ -n "$tn" ] && [[ "$tn" < "$ta" ]] || fail "A switched at $ta, before N started $NEW at ${tn:-never}"
	grep -qE 'alert=switch-sentry-timeout' "$A_SUP_LOG" && fail "A timed out"
	v_switched
	pass "A waited at H=$H; N started $NEW at $tn, A switched at $ta; chain at $(height)"
}

scenario_W() {
	v_up 30s
	a_wait_log 'alert=switch-sentry-timeout' 90 || fail "A: no switch-sentry-timeout"
	a_alert switch-sentry-timeout >&2
	a_wait_log 'alert=switch-done' 180 || fail "A: no switch-done after the timeout"
	wait_height $((H + 10)) 180 || fail "the chain did not pass H+10 (height $(height))"
	[ "$(node_version)" = "$NEW" ] || fail "A runs $(node_version), not $NEW"
	pass "N never switched; A switched after --switch-wait 30s; chain at $(height)"
}

last_started() { jq -r '.last_started' "$1/gnosupervisor.state"; } # last_started DATA_DIR

# a_hold N: hold A, whose supervisor confirms its Nth hold within a poll
# interval, the shell's own delays allowed for.
a_hold() {
	local t0=$SECONDS
	"$SUPERVISOR" hold --data-dir "$A_DIR" --reason "devnet $1" >>"$LOGS/hold-cli.log" 2>&1 || fail "gnosupervisor hold on A failed"
	a_wait_log "alert=operator-hold reason=\"devnet $1\"" 10 || fail "A: hold $1 not confirmed 10s after it was set"
	log "hold $1 confirmed after $((SECONDS - t0))s"
}
a_unhold() { "$SUPERVISOR" unhold --data-dir "$A_DIR" >>"$LOGS/hold-cli.log" 2>&1 || fail "gnosupervisor unhold on A failed"; }
a_not_switched() {
	grep -qE 'alert=(switching|switch-sentry-timeout)' "$A_SUP_LOG" && fail "A switched or timed out $1"
	return 0
}

scenario_X() {
	v_up 30s
	a_hold 1
	sleep 40 # longer than --switch-wait
	a_not_switched "under the hold"
	a_unhold
	sleep 15
	a_not_switched "right after the hold: the time on hold counted"
	[ "$(grep -cE 'alert=switch-waiting-sentries' "$A_SUP_LOG")" = 2 ] || fail "A does not wait for N again"
	a_hold 2
	sup_exit 30
	[ "$SUP_CODE" = 3 ] || fail "N's supervisor: exit $SUP_CODE, want 3 (prepare-only stop)"
	"$SUPERVISOR" switch --data-dir "$N_DIR" >>"$LOGS/switch-cli.log" 2>&1 || fail "gnosupervisor switch on N failed"
	SUP_DIR="$N_DIR"
	SUP_ARGS=(--role sentry --prepare-only)
	sup_start
	wait_log 'alert=switch-started' 120 || fail "N: no switch-started"
	sleep 5 # several polls
	a_not_switched "under the second hold, N ready"
	[ "$(last_started "$N_DIR")" = "$OLD" ] || fail "N: last_started $(last_started "$N_DIR") before $NEW committed a block"
	a_unhold
	a_wait_log 'alert=switching' 60 || fail "A did not switch once the hold was lifted"
	v_switched
	grep -qE 'alert=switch-sentry-timeout' "$A_SUP_LOG" && fail "A timed out"
	[ "$(last_started "$N_DIR")" = "$NEW" ] || fail "N: last_started $(last_started "$N_DIR"), not $NEW"
	[ "$(last_started "$A_DIR")" = "$NEW" ] || fail "A: last_started $(last_started "$A_DIR"), not $NEW"
	pass "A held twice at H=$H while it waited, switched after N; chain at $(height)"
}

cmd_run() {
	SCENARIO=${1:-}
	case "$SCENARIO" in [A-X]) ;; *) die "scenario: one of A..X" ;; esac
	need_gnoroot
	local t0=$SECONDS
	"scenario_$SCENARIO"
	show_log
	log "scenario $SCENARIO took $((SECONDS - t0))s; logs in $LOGS"
	[ "${KEEP:-}" = 1 ] || cmd_down
}

cmd_status() {
	echo "A height=$(height) version=$(node_version) H=$(cat "$RUN/halt_height" 2>/dev/null)"
	[ -d "$N_DIR" ] && echo "N height=$(n_height)" && SUP_DIR="$N_DIR"
	state
}

cmd_down() {
	sup_stop
	stop_pid supervisor-a "$SUPERVISOR"
	stop_native
	stop_pid nodeW "$BIN/gnoland-"
	stop_pid killer "$KILLER"
	stop_pid proxy "$PROXY_CMD"
	stop_pid snapserver "$SNAP_CMD"
	stop_pid ledgerserver "$LEDGER_CMD"
	rm -f "$FREEZE" "$SNAP_SLOW"
	# A gnoland the supervisor started and left behind (it should not).
	local d p
	for d in /proc/[0-9]*; do
		p=${d#/proc/}
		{ proc_is "$p" "$RUN/cache/" || proc_is "$p" "$RUN/cache-a/"; } && { kill -TERM "$p"; log "stopped orphan gnoland $p"; }
	done
	return 0
}

cmd_rm_registry() {
	docker rm -f "$REGISTRY_NAME" >/dev/null 2>&1 || true
	docker rmi "$IMAGE:$OLD" "$IMAGE:$NEW" "$IMAGE:$P1" "$IMAGE:$P2" "$IMAGE:$P3" >/dev/null 2>&1 || true
	log "removed $REGISTRY_NAME and $IMAGE:{$OLD,$NEW,$P1,$P2,$P3}"
}

case "${1:-}" in
setup) cmd_setup ;;
run) shift; cmd_run "$@" ;;
status) cmd_status ;;
down) cmd_down ;;
rm-registry) cmd_rm_registry ;;
*) sed -n '2,/^set -euo/p' "$0" | sed '$d'; exit 1 ;;
esac
