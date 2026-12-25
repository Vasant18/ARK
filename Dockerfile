FROM golang:1.27.4 AS build
ARG VERSION=dev
ARG COMMIT=
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath \
    -ldflags="-s -w -X github.com/Vasant18/ark/internal/buildinfo.Version=${VERSION} -X github.com/Vasant18/ark/internal/buildinfo.Commit=${COMMIT}" \
    -o /out/ ./cmd/ark ./cmd/arknode

FROM alpine:3.22
RUN adduser -D -u 10001 ark && mkdir -p /var/lib/ark /restored && chown ark /var/lib/ark /restored
COPY --from=build /out/ark /out/arknode /usr/local/bin/
USER ark
VOLUME /var/lib/ark
EXPOSE 7600
ENTRYPOINT ["arknode"]
CMD ["-dir", "/var/lib/ark/chunks", "-listen", "0.0.0.0:7600"]
