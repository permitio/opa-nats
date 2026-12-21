FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS builder

WORKDIR /src
ENV GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download && go mod verify

COPY cmd/opa-nats/main.go ./cmd/opa-nats/
COPY pkg/ ./pkg/
ARG TARGETOS
ARG TARGETARCH
RUN --network=none CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -mod=readonly -trimpath -buildvcs=false -o /out/opa ./cmd/opa-nats

FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /out/opa /usr/local/bin/opa
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/opa"]
