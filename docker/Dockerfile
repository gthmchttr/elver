# Elver on a small system without a shell. Connectors are images of their own, to be added:
#
#   FROM ghcr.io/gthmchttr/elver:0.2
#   COPY --from=ghcr.io/gthmchttr/elver:postgres-0.1 / /
#
# docker/image.sh lays out the files.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
ARG TARGETARCH
COPY ${TARGETARCH}/ /
COPY --chown=65532:65532 work/ /work/
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/elver"]
CMD ["--help"]
