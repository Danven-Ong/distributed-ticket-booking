FROM nginx:1.30.9-alpine@sha256:83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce
# Same version, with the reported Alpine fixes.
RUN apk upgrade --no-cache busybox busybox-binsh ssl_client
COPY ops/nginx/nginx.conf /etc/nginx/nginx.conf
