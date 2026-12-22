/*
Copyright 2026 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package garage

import (
	"fmt"
	"strings"
	"testing"
)

// The state of a migration is read back from a ConfigMap anybody with access to
// the namespace can edit. Whatever it holds, no phase may act on the plane that
// serves or on one that does not exist.
func FuzzParseMigrationState(f *testing.F) {
	f.Add("1", "2", string(phaseCopying), "")
	f.Add("2", "2", string(phaseDecommission), "[]")
	f.Add("x", "-1", "Unknown", `[{"bucket":"b","key":"k"}]`)
	f.Add("4294967296", "4294967297", string(phaseDraining), "{")

	f.Fuzz(func(t *testing.T, serving, other, phase, frozen string) {
		state := parseMigrationState(map[string]string{
			migrationKeyServing: serving, migrationKeyOther: other,
			migrationKeyPhase: phase, migrationKeyFrozenKeys: frozen,
		})
		if state.serving < firstIncarnation {
			t.Fatalf("serving plane %d", state.serving)
		}
		if state.other != 0 && (state.other < firstIncarnation || state.other == state.serving) {
			t.Fatalf("the other plane is %d, the serving one %d", state.other, state.serving)
		}
		if !knownPhase(state.phase) {
			t.Fatalf("phase %q", state.phase)
		}
		if state.phase.resizing() == state.migrating() && state.phase != phaseConverged {
			t.Fatalf("phase %q with the other plane %d", state.phase, state.other)
		}
	})
}

// A claim is deleted when it belongs to a retired data plane, so a claim must
// belong to exactly the StatefulSet whose name and ordinal it carries.
func FuzzClaimBelongsTo(f *testing.F) {
	f.Add("system-garage", "system-garage-i2", int32(0), "data-system-garage-i2-0")
	f.Add("a", "a-1", int32(1), "data--1")
	f.Add("a", "b", int32(7), "pod-4294967296")

	f.Fuzz(func(t *testing.T, set, other string, ordinal int32, raw string) {
		if n, ok := podOrdinal(raw); ok && (n < 0 || !strings.HasPrefix(raw, raw[:strings.LastIndex(raw, "-")]+"-")) {
			t.Fatalf("ordinal of %q = %d", raw, n)
		}
		if set == "" || ordinal < 0 {
			return
		}
		claim := fmt.Sprintf("data-%s-%d", set, ordinal)
		if !claimBelongsTo(claim, set) {
			t.Fatalf("claim %q does not belong to %q", claim, set)
		}
		if other != set && claimBelongsTo(claim, other) {
			t.Fatalf("claim %q of %q belongs to %q", claim, set, other)
		}
	})
}
