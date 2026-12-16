FROM golang@sha256:5cf287a799e6b94384bad13d16b14904c531f51ba65792237e122ce42b392f61 AS go
FROM ubuntu@sha256:534baea6a22c03a63003dbc8dbe78fe34bc0d7e595d9a9dc9834884ff530eb55 AS checks
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends ca-certificates clang libbpf-dev gcc make && rm -rf /var/lib/apt/lists/*
COPY --from=go /usr/local/go /usr/local/go
ENV PATH=/usr/local/go/bin:$PATH TMPDIR=/src/build-tmp
WORKDIR /src
RUN mkdir -p "$TMPDIR"
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
COPY bpf bpf
COPY Makefile ./
ENV TMPDIR=/src/build-tmp
RUN --mount=type=cache,id=kernel-poc-go127,target=/home/dev/.cache/go-build,sharing=locked mkdir -p "$TMPDIR" && go test -race ./... && make all && dpkg-query -W > build/packages.txt
