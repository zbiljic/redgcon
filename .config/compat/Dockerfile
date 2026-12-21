# Image for the client compatibility check. It builds the example server
# and runs it with redis-cli and redis-benchmark from an official Redis
# release. .config/compat/run.sh builds it from the repository's root and
# runs check.sh in it.
FROM golang:1.27.5-trixie AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /redgcon-server ./examples/server

FROM redis:8.12.2

COPY --from=build /redgcon-server /usr/local/bin/redgcon-server
COPY .config/compat/check.sh /usr/local/bin/compat-check

ENTRYPOINT ["compat-check"]
