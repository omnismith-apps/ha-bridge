# The binary is built outside the image: static, CGO_ENABLED=0, for the architecture of the image.
ARG BUILD_ARCH
FROM alpine:3.21

ARG BUILD_ARCH
ARG BUILD_VERSION

RUN apk add --no-cache ca-certificates tzdata

COPY ha-bridge /usr/bin/ha-bridge

ENTRYPOINT ["/usr/bin/ha-bridge", "run"]

LABEL org.opencontainers.image.source="https://github.com/omnismith-apps/ha-bridge" \
      io.hass.type="addon" \
      io.hass.arch="${BUILD_ARCH}" \
      io.hass.version="${BUILD_VERSION}"
