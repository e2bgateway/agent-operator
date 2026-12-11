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

package sdk

import (
	"net/http"
	"strings"
	"time"

	"k8s.io/client-go/rest"

	"github.com/e2bgateway/agent-operator/pkg/client/versioned"
)

// unaryTimeout bounds each non-streaming Event API call.
const unaryTimeout = 15 * time.Second

// Client accesses managed agent sessions and tasks via the Kubernetes API
// and the session event stream via the Event API.
type Client struct {
	kube       versioned.Interface
	eventBase  string // e.g. http://agent-event-api.agent-system.svc:8082
	httpClient *http.Client
	// streamClient has no timeout: SSE streams are long-lived.
	streamClient *http.Client
}

// Option customizes a Client built by NewClient.
type Option func(*Client)

// WithEventAPIURL sets the Event API base URL (trailing slashes are trimmed).
func WithEventAPIURL(url string) Option {
	return func(c *Client) { c.eventBase = strings.TrimRight(url, "/") }
}

// NewClient builds a Client from a Kubernetes REST config.
func NewClient(cfg *rest.Config, opts ...Option) (*Client, error) {
	kc, err := versioned.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	c := &Client{
		kube:         kc,
		httpClient:   &http.Client{Timeout: unaryTimeout},
		streamClient: &http.Client{},
	}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

// NewClientFromInterfaces builds a Client from an existing clientset (fakes
// supported) and an Event API base URL; with an empty URL, event calls fail.
func NewClientFromInterfaces(kc versioned.Interface, eventAPIURL string) *Client {
	return &Client{
		kube:         kc,
		eventBase:    strings.TrimRight(eventAPIURL, "/"),
		httpClient:   &http.Client{Timeout: unaryTimeout},
		streamClient: &http.Client{},
	}
}
