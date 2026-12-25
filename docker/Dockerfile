# The programs of a release on a small system without a shell. docker/image.sh lays out the files.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
ARG TARGETARCH
COPY ${TARGETARCH}/bin/ /usr/local/bin/
COPY ${TARGETARCH}/doc/ /usr/share/doc/
COPY --chown=65532:65532 work/ /work/
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/elver"]
CMD ["--help"]
