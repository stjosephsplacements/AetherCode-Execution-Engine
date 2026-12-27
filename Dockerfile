# syntax=docker/dockerfile:1

# ---- Build stage ----
FROM golang:1.27.5-alpine@sha256:8880bf9b77fb0f31eaf36b526f5a11eeaa808318e3d54468af6ec8771f2229fb AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download -x
COPY . .
RUN CGO_ENABLED=0 GOFLAGS="-trimpath" go build \
    -ldflags="-s -w -X github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/gateway.Version=${COMMIT_SHA:-dev}" \
    -o /out/aethercode-exec ./cmd/stj-exec

# ---- Runtime stage ----
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --no-create-home --uid 65532 aethercode
USER aethercode
COPY --from=build /out/aethercode-exec /usr/local/bin/aethercode-exec
# 5100 = HTTP gateway + SSE, 6060 = Prometheus metrics + pprof
EXPOSE 5100 6060
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
  CMD curl -fsS http://127.0.0.1:5100/api/v1/health || exit 1
ENTRYPOINT ["aethercode-exec"]
