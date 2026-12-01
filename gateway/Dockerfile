FROM rust:1-bookworm AS build
ARG CHORUX_BUILD_VERSION
ENV CHORUX_BUILD_VERSION=${CHORUX_BUILD_VERSION}
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
RUN cargo build --release --locked \
    && mkdir -p /out \
    && cp /src/target/release/chorux-gateway /out/chorux-gateway \
    && rm -rf /src/target /usr/local/cargo/registry /usr/local/cargo/git

FROM debian:bookworm-slim
COPY --from=build /out/chorux-gateway /usr/local/bin/chorux-gateway
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/chorux-gateway"]
