// SPDX-License-Identifier: AGPL-3.0-only
package kernel

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMakeRebuildsEmbeddedKernelPolicy(t *testing.T) {
	makefile, err := os.ReadFile(filepath.Join("..", "..", "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	for _, name := range []string{"cmd", "internal/kernel", "bpf", "build"} {
		if err := os.MkdirAll(filepath.Join(root, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"Makefile", "go.mod", "go.sum", "internal/kernel/input.go", "internal/kernel/supported-kernel.txt", "bpf/enforce.bpf.c", "build/poc", "build/control-plane", "build/enforce.bpf.o"} {
		content := []byte("fixture\n")
		if name == "Makefile" {
			content = makefile
		}
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, content, 0600); err != nil {
			t.Fatal(err)
		}
		stamp := time.Unix(100, 0)
		if strings.HasPrefix(name, "build/") {
			stamp = time.Unix(200, 0)
		}
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	deadline, ok := t.Deadline()
	if !ok {
		t.Fatal("configure the Go test deadline for the make fixture")
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "make", args...)
		cmd.Dir = root
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("make %v: %v\n%s", args, err, output)
		}
		return string(output)
	}
	run("-q", "build/poc", "build/control-plane", "build/enforce.bpf.o")
	target := filepath.Join(root, "internal/kernel/supported-kernel.txt")
	stamp := time.Unix(300, 0)
	if err := os.Chtimes(target, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range []struct{ goal, output string }{{"all", "build/poc"}, {"control", "build/control-plane"}} {
		output := run("-n", fixture.goal)
		if !strings.Contains(output, "go build -trimpath -o "+fixture.output+" ") {
			t.Fatalf("embedded target change did not rebuild %s:\n%s", fixture.output, output)
		}
	}
}
