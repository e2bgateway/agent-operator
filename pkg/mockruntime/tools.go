package mockruntime

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"sigs.k8s.io/yaml"
)

func sessionIDOf(req request) string {
	if req.Session != nil && req.Session.ID != "" {
		return req.Session.ID
	}
	return "default"
}

type agentConfig struct {
	Tools []struct {
		Name     string `json:"name"`
		Endpoint string `json:"endpoint"`
	} `json:"tools"`
}

func callTool(name string, args any, sessionID string) (any, error) {
	cfgPath := os.Getenv("AGENT_CONFIG_PATH")
	if cfgPath == "" {
		cfgPath = "/etc/agent/config.yaml"
	}
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		return nil, err
	}
	var cfg agentConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	var endpoint string
	for _, t := range cfg.Tools {
		if t.Name == name {
			endpoint = t.Endpoint
			break
		}
	}
	if endpoint == "" {
		return nil, fmt.Errorf("tool %s not in agent config", name)
	}
	body, err := json.Marshal(map[string]any{"sessionId": sessionID, "args": args})
	if err != nil {
		return nil, err
	}
	// tool server handlers read fields at top level; flatten args into the body
	var flat map[string]any
	_ = json.Unmarshal(body, &flat)
	if am, ok := args.(map[string]any); ok {
		for k, v := range am {
			flat[k] = v
		}
	}
	delete(flat, "args")
	body, _ = json.Marshal(flat)
	// Must outlast the tool server's own limits (bash caps at 120s).
	resp, err := (&http.Client{Timeout: 130 * time.Second}).Post(endpoint, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var result any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("tool status %d: %v", resp.StatusCode, result)
	}
	return result, nil
}
