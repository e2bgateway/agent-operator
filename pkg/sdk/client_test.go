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
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"github.com/e2bgateway/agent-operator/pkg/client/versioned/fake"
)

func TestNewClient(t *testing.T) {
	c, err := NewClient(&rest.Config{Host: "http://127.0.0.1:1"}, WithEventAPIURL("http://api.example:8082/"))
	require.NoError(t, err)
	require.NotNil(t, c.kube)
	require.Equal(t, "http://api.example:8082", c.eventBase)
}

func TestNewClientInvalidConfig(t *testing.T) {
	_, err := NewClient(&rest.Config{Host: "://bad"})
	require.Error(t, err)
}

func TestNewClientFromInterfaces(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := NewClientFromInterfaces(kc, "http://api.example:8082/")
	require.Equal(t, kc, c.kube)
	require.Equal(t, "http://api.example:8082", c.eventBase)
	require.NotNil(t, c.httpClient)
}
