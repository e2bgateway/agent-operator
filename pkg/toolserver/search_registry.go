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

package toolserver

import "os"

// ProviderFromEnv selects the search backend. Returns nil when unconfigured
// (web_search then answers 503 not-configured).
func ProviderFromEnv() SearchProvider {
	switch os.Getenv("SEARCH_PROVIDER") {
	case "tavily":
		if key := os.Getenv("TAVILY_API_KEY"); key != "" {
			return NewTavilyProvider(key)
		}
	case "searxng":
		if u := os.Getenv("SEARXNG_URL"); u != "" {
			return NewSearXNGProvider(u)
		}
	default: // bing
		if key := os.Getenv("BING_SEARCH_KEY"); key != "" {
			return NewBingProvider(key)
		}
	}
	return nil
}
