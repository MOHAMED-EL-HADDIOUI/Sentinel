FROM rust:1.85 AS b
WORKDIR /b
COPY services/ingest ./
RUN cargo build --release
FROM debian:bookworm-slim
COPY --from=b /b/target/release/sentinel-ingest /usr/local/bin/s
CMD ["s"]
