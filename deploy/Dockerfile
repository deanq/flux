FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/flux ./cmd/flux

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/flux /flux
# Signaling (TCP) and TURN relay (UDP).
EXPOSE 8080/tcp 3478/udp
ENTRYPOINT ["/flux", "signal"]
