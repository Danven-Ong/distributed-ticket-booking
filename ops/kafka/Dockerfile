FROM apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7
USER root
# Keep the broker/client protocol version while updating the reported Alpine fixes.
RUN apk upgrade --no-cache brotli-libs libexpat libfontenc musl musl-utils \
        busybox busybox-binsh ssl_client libcrypto3 libssl3 openssl sqlite-libs
USER appuser
