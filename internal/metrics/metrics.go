// Copyright The prometheus-operator Authors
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

// Adapted from prometheus-operator internal/metrics. RegisterBuildInfo is an
// addition: controller-runtime's global registry already carries Go runtime
// (MetricsAll), process, workqueue and client-go metrics registered at init
// time, so the operator only augments it with build info instead of replacing
// it (replacing would drop those metrics; re-registering Go/process collectors
// panics on duplicate descriptors).

//nolint:revive
package metrics

import (
	"regexp"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/collectors/version"
)

// NewRegistry returns a standalone registry with the default runtime,
// process and build-version collectors.
func NewRegistry(program string) *prometheus.Registry {
	r := prometheus.NewRegistry()
	r.MustRegister(
		collectors.NewGoCollector(
			collectors.WithGoCollectorRuntimeMetrics(
				collectors.MetricsGC,
				collectors.MetricsScheduler,
				collectors.MetricsMemory,
				collectors.GoRuntimeMetricsRule{Matcher: regexp.MustCompile(`^/sync/.*`)},
			),
		),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		version.NewCollector(program),
	)
	return r
}

// RegisterBuildInfo adds the program build-version collector to an existing
// registerer. Go runtime and process collectors are intentionally NOT added:
// the intended target (controller-runtime's global registry) already has both.
func RegisterBuildInfo(r prometheus.Registerer, program string) {
	r.MustRegister(version.NewCollector(program))
}
