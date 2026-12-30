// Copyright e2bgateway
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestExitWithFlush runs the helper in a subprocess (it calls os.Exit) and
// verifies the shutdown flush runs before exit with a bounded context.
func TestExitWithFlush(t *testing.T) {
	if os.Getenv("TEST_EXIT_WITH_FLUSH") == "1" {
		exitWithFlush(func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			fmt.Printf("flushed bounded=%v within5s=%v\n", ok, ok && time.Until(deadline) > 0 && time.Until(deadline) <= 5*time.Second)
			return nil
		}, 42)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestExitWithFlush$")
	cmd.Env = append(os.Environ(), "TEST_EXIT_WITH_FLUSH=1")
	out, err := cmd.CombinedOutput()
	var ee *exec.ExitError
	require.ErrorAs(t, err, &ee, "subprocess must exit non-zero")
	require.Equal(t, 42, ee.ExitCode())
	require.Contains(t, string(out), "flushed bounded=true within5s=true", "flush must run before exit with a 5s-bounded context")
}
