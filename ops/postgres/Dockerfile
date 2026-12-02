FROM postgres:18.6-alpine@sha256:9ba53c7d41ea093baf5c1ba635ba5434c4f979880527d49bb7d9237d3193085b
# Preserve PostgreSQL and the official entrypoint/data layout. Change its single
# root-to-postgres helper call to su-exec, which supports that interface.
# Remove the Go-based helper from the runtime filesystem rather than suppress its findings.
RUN apk upgrade --no-cache krb5-libs libxml2 libxslt busybox busybox-binsh ssl_client libcrypto3 libssl3 \
    && apk add --no-cache su-exec \
    && test "$(grep -c 'exec gosu postgres' /usr/local/bin/docker-entrypoint.sh)" -eq 1 \
    && sed -i 's/exec gosu postgres/exec su-exec postgres/' /usr/local/bin/docker-entrypoint.sh \
    && rm /usr/local/bin/gosu
