# Build the upstream gosu 1.20 release with a patched Go standard library.
# Keep the compiler, module cache and build tools out of the database image.
FROM golang:1.27.5-trixie AS helper
RUN CGO_ENABLED=0 GOTOOLCHAIN=local GOBIN=/out go install -trimpath \
    github.com/tianon/gosu@29b939aa5bd4dc588af765b8248f6e39150d2565

# Keep the official entrypoint, Debian release, data path and PostgreSQL major.
FROM postgres:16-trixie
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get -y upgrade \
    && rm -rf /var/lib/apt/lists/*
COPY --from=helper /out/gosu /usr/local/bin/gosu
RUN gosu --version && gosu postgres postgres --version
