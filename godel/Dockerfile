ARG GO_IMAGE=golang:1.25
FROM ${GO_IMAGE} AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/mini-scheduler ./cmd/godel-aio

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/mini-scheduler /mini-scheduler
USER 65532:65532
ENTRYPOINT ["/mini-scheduler"]
