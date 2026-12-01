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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func gatherNames(t *testing.T, g prometheus.Gatherer) map[string]bool {
	t.Helper()
	families, err := g.Gather()
	require.NoError(t, err)
	names := map[string]bool{}
	for _, f := range families {
		names[f.GetName()] = true
	}
	return names
}

func TestNewRegistry(t *testing.T) {
	r := NewRegistry("agent_operator")
	names := gatherNames(t, r)
	// Go runtime, process and build-version collectors must all be present.
	require.True(t, names["go_goroutines"], "go collector missing")
	require.True(t, names["process_open_fds"], "process collector missing")
	require.True(t, names["agent_operator_build_info"], "version collector missing")
}

func TestRegisterIntoExistingRegistry(t *testing.T) {
	// Mirrors the operator wiring: an existing registry (controller-runtime's
	// global one already carries init-time metrics) gains the collectors
	// without losing what was registered before.
	r := prometheus.NewRegistry()
	pre := prometheus.NewGauge(prometheus.GaugeOpts{Name: "pre_existing"})
	r.MustRegister(pre)
	pre.Set(1)

	Register(r, "agent_operator")

	names := gatherNames(t, r)
	require.True(t, names["pre_existing"], "pre-existing metric lost")
	require.True(t, names["go_goroutines"])
	require.True(t, names["agent_operator_build_info"])
}
