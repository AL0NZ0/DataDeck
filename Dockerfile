FROM node:22-bookworm-slim AS web
WORKDIR /src/web
ARG NPM_REGISTRY=https://registry.npmmirror.com
COPY web/package.json web/package-lock.json ./
RUN npm ci --registry="$NPM_REGISTRY" --replace-registry-host=always --no-audit --no-fund
COPY web/index.html web/tsconfig.json web/vite.config.ts ./
COPY web/src/ ./src/
COPY web/static/logo.svg ./static/logo.svg
RUN npm run build

FROM golang:1.26-bookworm AS build
WORKDIR /src
ARG GOPROXY=https://mirrors.aliyun.com/goproxy/,https://goproxy.cn
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY *.go ./
COPY internal/statecheck/ ./internal/statecheck/
COPY web/src/engineCapabilities.json ./web/src/engineCapabilities.json
COPY --from=web /src/web/static/ ./web/static/
RUN CGO_ENABLED=1 go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/datadeck .

FROM debian:bookworm-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/share/zoneinfo/ /usr/share/zoneinfo/
COPY --from=build /out/datadeck /usr/local/bin/datadeck
RUN mkdir -m 0700 /data && chown 10001:10001 /data
USER 10001:10001
WORKDIR /data
EXPOSE 7788
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["/usr/local/bin/datadeck","-healthcheck", "-container-network", "-sync-state", "/data/sync.json"]
ENTRYPOINT ["/usr/local/bin/datadeck"]
CMD ["-sync-state", "/data/sync.json", "-backup-dir", "/data/backups"]
