# Step1: build the binary
FROM golang:1.27.1-alpine AS build
WORKDIR /src
COPY go.mod go.sum* ./
COPY *.go ./
RUN CGO_ENABLED=0 go build -o /phlox .

# Step2: tiny runtime image
FROM alpine:3.20
COPY --from=build /phlox /phlox
VOLUME /data
EXPOSE 6380
ENTRYPOINT ["/phlox"]
CMD ["-addr", ":6380", "-aof", "/data/appendonly.aof", "-fsync", "everysec"] 