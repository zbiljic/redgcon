# Image for mutation testing with gomu. .config/mutation/run.sh builds it
# and runs it with CPU, memory and process limits.
FROM golang:1.27.5-trixie

# renovate: datasource=go depName=github.com/sivchari/gomu
ARG GOMU_VERSION=v0.3.0

RUN go install github.com/sivchari/gomu/cmd/gomu@${GOMU_VERSION}

COPY entrypoint.sh /usr/local/bin/mutation-entrypoint

ENTRYPOINT ["mutation-entrypoint"]
