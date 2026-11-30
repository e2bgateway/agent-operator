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
