#!/usr/bin/env bash
# Runs the release check's sandbox tests in containers hardened like the
# deployments (cap_drop ALL, no-new-privileges, read-only root fs):
#
#   1. as root with CAP_SETUID and CAP_SETGID only, like the gnosupervisor
#      Ansible role: the sandbox switches to another user and stops a run
#      through the kill helper;
#   2. as uid 65532 with no capability, like deploy/compose.yml: the sandbox
#      runs the binary as that user (--version-check-same-user).
#
# `go test` as a normal user covers neither.
#
# Usage: test-sandbox-container.sh
#
# Needs docker and Go. Not privileged. The test binary and the probes are
# built here, static, and mounted read-only. Set GNOSUPERVISOR_REAL_GNOLAND
# to a directory holding gnoland-v1.8.1 and gnoland-v1.9.0 (extracted from
# the release images) to also check real binaries. IMAGE (default: the
# gnoland v1.9.0 release image) only provides a root file system.
set -euo pipefail

cd "$(dirname "$0")/.."
IMAGE=${IMAGE:-ghcr.io/gnolang/gno/gnoland:v1.9.0}
work=$(mktemp -d "${TMPDIR:-/tmp}/gnosupervisor-sandbox-test.XXXXXX")
trap 'rm -rf "$work"' EXIT
# Root in the container has no CAP_DAC_OVERRIDE: it reads only what others
# may.
chmod 0755 "$work"

export CGO_ENABLED=0
go test -c -o "$work/supervisor.test" ./internal/supervisor
go test -c -o "$work/gnosupervisor.test" ./cmd/gnosupervisor
for mode in drop sleep sameuser; do
	go build -ldflags "-X main.mode=$mode" -o "$work/sandboxprobe-$mode" ./internal/supervisor/testdata/sandboxprobe/main.go
done
real=()
if [[ -n ${GNOSUPERVISOR_REAL_GNOLAND:-} ]]; then
	real=(-v "$GNOSUPERVISOR_REAL_GNOLAND:/real:ro" -e GNOSUPERVISOR_REAL_GNOLAND=/real)
fi

# The tests' cache is under /tmp, mounted exec (Docker's default is noexec;
# a deployment's cache is a volume).
run() {
	docker run --rm \
		--cap-drop ALL --security-opt no-new-privileges:true --read-only --tmpfs /tmp:exec \
		--pids-limit 512 --memory 4g \
		-v "$work:/w:ro" -e GNOSUPERVISOR_SANDBOX_PROBES=/w "${real[@]}" \
		--entrypoint "${entrypoint:-/w/supervisor.test}" "$@"
}
echo "== as root, CAP_SETUID and CAP_SETGID"
run --user 0:0 --cap-add SETUID --cap-add SETGID "$IMAGE" -test.v -test.count=1 -test.run 'Sandbox'
echo "== as uid 65532, no capability"
run --user 65532:65532 "$IMAGE" -test.v -test.count=1 -test.run 'TestVersionSandboxSameUser|TestCheckVersionSandbox|TestVersionSandboxRealReleases|TestVersionHelperRefuses|TestNodeRelay'
echo "== the self-test runs the supervisor's own binary, both ways"
entrypoint=/w/gnosupervisor.test run --user 0:0 --cap-add SETUID --cap-add SETGID "$IMAGE" -test.v -test.count=1 -test.run 'SelfTest'
entrypoint=/w/gnosupervisor.test run --user 65532:65532 "$IMAGE" -test.v -test.count=1 -test.run 'SelfTest'
