FROM rust:1.83-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN useradd --create-home --uid 10001 phasecompass
COPY --from=build /src/target/release/phasecompass-lab /usr/local/bin/
COPY --from=build /src/target/release/phasecompass-udp /usr/local/bin/
USER phasecompass
ENTRYPOINT ["phasecompass-lab"]
CMD ["baseline"]

