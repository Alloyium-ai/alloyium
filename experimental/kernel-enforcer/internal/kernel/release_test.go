// SPDX-License-Identifier: AGPL-3.0-only
package kernel

import (
	"regexp"
	"strings"
	"testing"
)

func TestConfiguredKernelRelease(t *testing.T) {
	target := strings.TrimSpace(supportedKernelRelease)
	if !regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+-[0-9]+-generic$`).MatchString(target) {
		t.Fatalf("invalid guest target configuration: %q", target)
	}
	if err := checkKernelRelease(target); err != nil {
		t.Fatalf("configured guest kernel rejected: %v", err)
	}
	for _, release := range []string{"", "unsupported", target + "-different"} {
		if err := checkKernelRelease(release); err == nil {
			t.Fatalf("unsupported guest kernel accepted: %q", release)
		}
	}
}
