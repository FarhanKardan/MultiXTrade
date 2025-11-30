# Golang backend environment build container
FROM golang:1.16 AS build

MAINTAINER Alireza Josheghani "josheghani.dev@gmail.com"

WORKDIR /build
ADD . .

RUN go build -o bin/environment ./pkg/environment/cmd
RUN go build -o bin/resource ./pkg/resource/cmd

# Deploy container
FROM ubuntu:latest AS deploy

MAINTAINER Alireza Josheghani "josheghani.dev@gmail.com"

ARG ENVOY_VERSION=${ENVOY_VERSION:-1.19.0}
ENV DEBIAN_FRONTEND noninteractive

RUN apt-get update &&\
    apt-get -y dist-upgrade

# Installing prerequisits
RUN apt-get install -y \
    apt-transport-https \
    ca-certificates \
    curl \
    supervisor \
    net-tools

# Copying environment grpc server binary to /usr/src/app
WORKDIR /usr/src/app
COPY --from=build /build/bin/environment .
COPY --from=build /build/bin/resource .

# Installing envoy
WORKDIR /usr/src/envoy

RUN curl -OL https://archive.tetratelabs.io/envoy/download/v${ENVOY_VERSION}/envoy-v${ENVOY_VERSION}-linux-amd64.tar.xz

RUN echo 25486044d4bd50a6350b4a132ca00b743bdf3d042b8cedc7f203d007ea7904b7 envoy-v${ENVOY_VERSION}-linux-amd64.tar.xz | \
    sha256sum --check

RUN tar -xf envoy-v${ENVOY_VERSION}-linux-amd64.tar.xz
RUN mv envoy-v${ENVOY_VERSION}-linux-amd64/bin/envoy /usr/bin/envoy

COPY .ci/envoy/envoy.yaml /usr/src/envoy/envoy.yaml

WORKDIR /usr/src/supervisor
COPY .ci/supervisord.conf .

# Envoy
EXPOSE 5000

# websocket
EXPOSE 3000

# gRPC server
EXPOSE 50051

EXPOSE 50052

# Start supervisord
CMD ["supervisord", "-c", "/usr/src/supervisor/supervisord.conf"]
