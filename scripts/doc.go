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

// Package scripts is the standalone build-tools module. It has no importable
// code of its own (tools.go is behind the "tools" build tag and imports
// programs); this file gives package-loading tools such as govulncheck a
// loadable package so the module can be scanned in -scan=module mode.
package scripts
