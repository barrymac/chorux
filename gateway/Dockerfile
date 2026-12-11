# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src

# Layer 1: dependency-only release build cached in Kaniko (`<registry>/chorux-gateway/cache`).
# ARG CHORUX_BUILD_VERSION and ARG GIT_SHA are deliberately declared AFTER this layer
# so version bumps and source-only commits hit 100% of the compiled crates.io deps.
COPY Cargo.toml Cargo.lock build.rs ./
RUN mkdir -p src \
 && printf 'fn main() {}\n' > src/main.rs \
 && CHORUX_BUILD_VERSION=0.0.0 cargo build --release --locked \
 && rm -rf src

# Layer 2: real sources + release version / commit SHA (only compiles chorux-gateway)
ARG CHORUX_BUILD_VERSION
ARG GIT_SHA
ENV CHORUX_BUILD_VERSION=${CHORUX_BUILD_VERSION}
ENV GIT_SHA=${GIT_SHA}
COPY src ./src
RUN touch src/main.rs \
 && cargo build --release --locked \
 && mkdir -p /out \
 && cp /src/target/release/chorux-gateway /out/chorux-gateway \
 && rm -rf /src/target /usr/local/cargo/registry /usr/local/cargo/git

FROM debian:bookworm-slim
COPY --from=build /out/chorux-gateway /usr/local/bin/chorux-gateway
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/chorux-gateway"]
