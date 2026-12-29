ARG VERSION=dev

FROM golang:1.26.5-bookworm AS build
WORKDIR /src
# Dependencies are resolved from go.mod/go.sum; no vendor cache is committed.
COPY . .

FROM build AS agent-build
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/loadmon-agent ./cmd/loadmon-agent

FROM build AS server-build
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/loadmon-server ./cmd/loadmon-server

FROM alpine:3.22 AS runtime-base
RUN test -s /etc/ssl/certs/ca-certificates.crt || apk add --no-cache ca-certificates \
    && test -s /etc/ssl/certs/ca-certificates.crt \
    && addgroup -S -g 10001 loadmon \
    && adduser -S -D -H -u 10001 -G loadmon loadmon \
    && mkdir -p /var/lib/loadmon-agent /var/lib/loadmon-server \
    && chown -R 10001:10001 /var/lib/loadmon-agent /var/lib/loadmon-server

FROM runtime-base AS agent
ARG VERSION
LABEL org.opencontainers.image.title="loadmon-agent" \
      org.opencontainers.image.version="${VERSION}"
COPY --from=agent-build /out/loadmon-agent /usr/local/bin/loadmon-agent
USER 10001:10001
VOLUME ["/var/lib/loadmon-agent"]
ENTRYPOINT ["/usr/local/bin/loadmon-agent"]
CMD ["run", "--config", "/etc/loadmon/agent.json"]

FROM runtime-base AS server
ARG VERSION
LABEL org.opencontainers.image.title="loadmon-server" \
      org.opencontainers.image.version="${VERSION}"
COPY --from=server-build /out/loadmon-server /usr/local/bin/loadmon-server
USER 10001:10001
VOLUME ["/var/lib/loadmon-server"]
EXPOSE 8443
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -Y off -q -O /dev/null --no-check-certificate https://127.0.0.1:8443/login || exit 1
ENTRYPOINT ["/usr/local/bin/loadmon-server"]
CMD ["serve", "--database", "/var/lib/loadmon-server/loadmon.db", "--listen", "0.0.0.0:8443", "--tls-cert", "/var/lib/loadmon-server/tls/server.crt", "--tls-key", "/var/lib/loadmon-server/tls/server.key", "--cookie-secure"]
