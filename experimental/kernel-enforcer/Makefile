.PHONY: all test control
KERNEL_INPUTS := $(shell find cmd internal -name '*.go') internal/kernel/supported-kernel.txt go.mod go.sum
all: build/poc build/enforce.bpf.o

build/poc: $(KERNEL_INPUTS)
	mkdir -p build
	CGO_ENABLED=0 go build -trimpath -o $@ ./cmd/poc

build/enforce.bpf.o: bpf/enforce.bpf.c
	mkdir -p build
	clang -O2 -g -target bpf -D__TARGET_ARCH_x86 -I/usr/include/x86_64-linux-gnu -c $< -o $@

control: build/control-plane

build/control-plane: $(KERNEL_INPUTS)
	mkdir -p build
	CGO_ENABLED=0 go build -trimpath -o $@ ./cmd/control-plane

test:
	go test -race ./...
