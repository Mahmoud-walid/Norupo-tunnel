# syntax=docker/dockerfile:1.7
#
# Builds norupo-server (default target) and the norupo agent (`--target agent`)
# from source into static musl binaries on a distroless base: no shell, no
# package manager, no libc, running as an unprivileged user.
#
#   docker build -t norupo-server .
#   docker build -t norupo --target agent .
#
# Release images are built from the published binaries instead; see
# Dockerfile.release.

ARG RUST_VERSION=1

FROM rust:${RUST_VERSION}-alpine AS build
# musl-dev provides the C runtime that ring's assembly links against. protoc is
# vendored by norupo-proto, so no other build tool is needed.
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p norupo-server -p norupo \
 && mkdir -p /out/state \
 && cp target/release/norupo-server target/release/norupo /out/

# The agent. Configure it with flags or NORUPO_* variables, e.g.
#   docker run --rm --network host norupo http 3000 --server https://edge:7000 --token ...
FROM gcr.io/distroless/static-debian12:nonroot AS agent
COPY --from=build /out/norupo /usr/local/bin/norupo
ENTRYPOINT ["/usr/local/bin/norupo"]

# The edge. Listens on unprivileged ports so it can run as non-root; map them
# to 80/443 on the host. State (private CA, ACME account, certificates) lives
# in /var/lib/norupo, which should be a volume.
FROM gcr.io/distroless/static-debian12:nonroot AS server
COPY --from=build /out/norupo-server /usr/local/bin/norupo-server
COPY --from=build --chown=nonroot:nonroot /out/state /var/lib/norupo
ENV NORUPO_CONTROL_ADDR=0.0.0.0:7000 \
    NORUPO_HTTP_ADDR=0.0.0.0:8080 \
    NORUPO_HTTPS_ADDR=0.0.0.0:8443 \
    NORUPO_PEER_ADDR=0.0.0.0:7100 \
    NORUPO_TLS_DIR=/var/lib/norupo/tls
VOLUME ["/var/lib/norupo"]
EXPOSE 7000 7100 8080 8443
HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/norupo-server", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/norupo-server"]
