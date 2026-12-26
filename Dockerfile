FROM rust:1.100-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /app/target/release/switchyard-proxy /switchyard-proxy
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/switchyard-proxy"]
