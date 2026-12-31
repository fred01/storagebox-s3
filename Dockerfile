FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 s3
COPY --from=build /src/target/release/storagebox-s3 /usr/local/bin/
USER s3
ENV LISTEN=0.0.0.0:8014
EXPOSE 8014
ENTRYPOINT ["storagebox-s3"]
