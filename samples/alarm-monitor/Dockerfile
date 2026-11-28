# Build from the repository root: docker build -f samples/alarm-monitor/Dockerfile .
# Cross-compiles static musl binaries for linux/amd64 and linux/arm64 from $BUILDPLATFORM without QEMU.
FROM --platform=$BUILDPLATFORM rust:1.96-slim-bookworm@sha256:e18a79fc84dfcfc3ab5ba72290398a644c135c97eaa881447fddc354ee4701a3 AS build
ARG BUILDARCH
RUN dpkg --add-architecture amd64 && dpkg --add-architecture arm64 \
    && apt-get update \
    && cross_pkg=$(case "$BUILDARCH" in amd64) echo gcc-aarch64-linux-gnu ;; arm64) echo gcc-x86-64-linux-gnu ;; *) echo "unsupported BUILDARCH=$BUILDARCH" >&2; exit 1 ;; esac) \
    && apt-get install -y --no-install-recommends musl-dev:amd64 musl-dev:arm64 gcc "$cross_pkg" \
    && rm -rf /var/lib/apt/lists/* \
    && rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl \
    && x86_cc=$([ "$BUILDARCH" = amd64 ] && echo gcc || echo x86_64-linux-gnu-gcc) \
    && arm_cc=$([ "$BUILDARCH" = arm64 ] && echo gcc || echo aarch64-linux-gnu-gcc) \
    && x86_ar=$([ "$BUILDARCH" = amd64 ] && echo ar || echo x86_64-linux-gnu-ar) \
    && arm_ar=$([ "$BUILDARCH" = arm64 ] && echo ar || echo aarch64-linux-gnu-ar) \
    && x86_ranlib=$([ "$BUILDARCH" = amd64 ] && echo ranlib || echo x86_64-linux-gnu-ranlib) \
    && arm_ranlib=$([ "$BUILDARCH" = arm64 ] && echo ranlib || echo aarch64-linux-gnu-ranlib) \
    && printf '#!/bin/sh\nexec %s "$@" -specs /usr/lib/x86_64-linux-musl/musl-gcc.specs\n' "$x86_cc" > /usr/local/bin/x86_64-linux-musl-gcc \
    && printf '#!/bin/sh\nexec %s "$@" -specs /usr/lib/aarch64-linux-musl/musl-gcc.specs\n' "$arm_cc" > /usr/local/bin/aarch64-linux-musl-gcc \
    && ln -sf "$(command -v "$x86_ar")" /usr/local/bin/x86_64-linux-musl-ar \
    && ln -sf "$(command -v "$arm_ar")" /usr/local/bin/aarch64-linux-musl-ar \
    && ln -sf "$(command -v "$x86_ranlib")" /usr/local/bin/x86_64-linux-musl-ranlib \
    && ln -sf "$(command -v "$arm_ranlib")" /usr/local/bin/aarch64-linux-musl-ranlib \
    && chmod +x /usr/local/bin/x86_64-linux-musl-gcc /usr/local/bin/aarch64-linux-musl-gcc
ENV CC_x86_64_unknown_linux_musl=x86_64-linux-musl-gcc \
    AR_x86_64_unknown_linux_musl=x86_64-linux-musl-ar \
    RANLIB_x86_64_unknown_linux_musl=x86_64-linux-musl-ranlib \
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld \
    CC_aarch64_unknown_linux_musl=aarch64-linux-musl-gcc \
    AR_aarch64_unknown_linux_musl=aarch64-linux-musl-ar \
    RANLIB_aarch64_unknown_linux_musl=aarch64-linux-musl-ranlib \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# Every workspace member: cargo needs all of them to resolve the workspace.
COPY examples ./examples
COPY samples ./samples
ARG TARGETARCH
RUN --mount=type=cache,id=superset-module-sdk-rs-cargo-registry,sharing=locked,target=/usr/local/cargo/registry \
    --mount=type=cache,id=superset-module-sdk-rs-target,sharing=locked,target=/src/target \
    case "$TARGETARCH" in \
      amd64) target=x86_64-unknown-linux-musl; machine='Advanced Micro Devices X86-64' ;; \
      arm64) target=aarch64-unknown-linux-musl; machine='AArch64' ;; \
      *) echo "unsupported TARGETARCH=$TARGETARCH" >&2; exit 1 ;; \
    esac \
    && cargo build --release --locked --target "$target" -p alarm-monitor \
    && cp "target/$target/release/alarm-monitor" /module \
    && readelf -h /module | grep -q "$machine" && ! readelf -l /module | grep -q INTERP

# A Superset runs the module as uid 10001 on a read-only file system.
FROM alpine:3.23@sha256:ff7f0c727dd796aa36787bfcd9a64bf35a6ce72a73451b3359fde849b6703d63
COPY --from=build /module /module
USER 10001
EXPOSE 8080
ENTRYPOINT ["/module"]
