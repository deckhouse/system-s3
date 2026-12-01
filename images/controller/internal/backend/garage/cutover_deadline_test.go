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

package garage_test

import (
	"testing"

	"github.com/deckhouse/system-s3/images/controller/internal/backend/garage"
	"github.com/deckhouse/system-s3/images/controller/internal/sts"
)

// TestACutoverThatGivesUpOutlivesTheKeysItFroze: the keys a cutover froze are not
// given their write access back, so none may be alive when it gives up.
func TestACutoverThatGivesUpOutlivesTheKeysItFroze(t *testing.T) {
	if garage.CutoverDeadline < sts.MaxDuration {
		t.Errorf("a cutover gives up after %s while a key may live %s: the frozen keys stay read-only",
			garage.CutoverDeadline, sts.MaxDuration)
	}
}
