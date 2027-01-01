# syntax=docker/dockerfile:1
# vadlab in a container (Windows via Docker Desktop, or Linux). Build from the repo root: vadlab compiles the engine's
# own crates/agent/src/vad.rs, sttgate.rs and talker.rs. Usually through compose.yaml next to this file.

FROM rust:1.100.1-bookworm AS build
WORKDIR /src
COPY crates/agent/src/vad.rs crates/agent/src/sttgate.rs crates/agent/src/talker.rs crates/agent/src/
COPY tools/vadlab tools/vadlab
WORKDIR /src/tools/vadlab
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/tools/vadlab/target \
    cargo build --release --locked && cp target/release/vadlab /vadlab

# TinyASR's Hindi pack and its VAD (huggingface.co/TelegramMessenger/TinyASR, Apache-2.0), checked against the sums
# recorded in tools/vadlab/RESULTS.md. Build with --build-arg TINYASR=0 to leave them out (TinyASR then stays off).
FROM debian:bookworm-slim AS models
ARG TINYASR=1
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
WORKDIR /models
RUN if [ "$TINYASR" = "1" ]; then \
      base=https://huggingface.co/TelegramMessenger/TinyASR/resolve/main/models; \
      curl -fsSL "$base/hi-mr-ur.tzf.gz" | gunzip > hi-mr-ur.tzf && \
      curl -fsSL "$base/silero_vad.onnx.gz" | gunzip > silero_vad.onnx && \
      printf '%s\n' \
        '8b936c34c4aa1857425c016e5e304db87419129d3509835fd539ade5ddd4a133  hi-mr-ur.tzf' \
        'f6f4407b41e05e277e7f5cfd9b9ae957b1dfe763c6076a934734c0b448e09b31  silero_vad.onnx' | sha256sum -c -; \
    fi

FROM debian:bookworm-slim
COPY --from=build /vadlab /usr/local/bin/vadlab
COPY --from=models /models /models
# TinyASR loads these when they exist; without them the page says "TinyASR failed to load" and everything else works.
ENV VADLAB_ADDR=0.0.0.0:8790 TINYASR_MODEL=/models/hi-mr-ur.tzf TINYASR_VAD=/models/silero_vad.onnx
WORKDIR /data
EXPOSE 8790
ENTRYPOINT ["vadlab"]
