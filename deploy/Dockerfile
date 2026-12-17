# gnosupervisor as the container's main process. The image holds no gnoland:
# the supervisor pulls each release from the image digest the ledger records,
# verifies it, and runs gnoland as its child. No Docker socket is needed.
#
# Build from the repository root:
#   docker build -f deploy/Dockerfile -t gnosupervisor .
#
# The build stage runs on the builder's platform and cross-compiles for the
# target (linux/amd64 or linux/arm64, the platforms the release check's
# seccomp filter supports); the final stage runs no command, so a
# multi-platform build needs no emulation.

FROM --platform=$BUILDPLATFORM golang:1.26.1-bookworm@sha256:ab3d6955bbc813a0f3fdf220c1d817dd89c0b3f283777db8ece4a32fe7858edd AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
	CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
	go build -trimpath -o /out/gnosupervisor ./cmd/gnosupervisor
# The cache directory must be owned by the supervisor's user and writable by
# no one else (the supervisor checks); the data directory holds the node's
# keys. Named volumes copy this ownership and mode on first use.
RUN mkdir /out/data /out/cache

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/gnosupervisor /usr/bin/gnosupervisor
COPY --from=build --chown=65532:65532 --chmod=700 /out/data /data
COPY --from=build --chown=65532:65532 --chmod=700 /out/cache /cache
USER 65532:65532
VOLUME ["/data", "/cache"]
ENTRYPOINT ["/usr/bin/gnosupervisor"]
CMD ["run", \
	"--ledger", "/etc/gnosupervisor/upgrades.json", \
	"--genesis", "/etc/gnosupervisor/genesis.json", \
	"--data-dir", "/data", \
	"--cache-dir", "/cache"]
