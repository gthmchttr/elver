# Only the files of one connector, to be copied into an image of elver. See docker/Dockerfile.
FROM scratch
ARG TARGETARCH
COPY ${TARGETARCH}/ /
