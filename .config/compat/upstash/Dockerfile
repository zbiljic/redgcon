# Image for the check with the Upstash client. It builds examples/rest and
# runs it with @upstash/redis on Node. .config/compat/run.sh builds it from
# the repository's root and runs check.mjs in it.
FROM golang:1.27.5-trixie AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /redgcon-rest ./examples/rest

FROM node:26.15.1-trixie-slim

WORKDIR /check
COPY .config/compat/upstash/package.json .config/compat/upstash/package-lock.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY --from=build /redgcon-rest /usr/local/bin/redgcon-rest
COPY .config/compat/upstash/check.mjs ./

ENTRYPOINT ["node", "--test", "--test-reporter=spec", "check.mjs"]
