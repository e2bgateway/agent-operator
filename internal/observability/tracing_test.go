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

package observability

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestSetupTracingDisabled(t *testing.T) {
	prev := otel.GetTracerProvider()
	shutdown, err := SetupTracing(context.Background(), TracingOptions{})
	require.NoError(t, err)
	require.NotNil(t, shutdown)
	require.Same(t, prev, otel.GetTracerProvider(), "disabled setup must leave the global provider in place")
	require.NoError(t, shutdown(context.Background()))
}

// The endpoint is never dialed: otlptracegrpc.New builds a lazy grpc.ClientConn
// and no span is ended, so shutdown flushes an empty batch without any export.
func TestSetupTracingEnabled(t *testing.T) {
	for _, tc := range []struct {
		name     string
		insecure bool
	}{
		{name: "tls", insecure: false},
		{name: "insecure", insecure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev := otel.GetTracerProvider()
			t.Cleanup(func() { otel.SetTracerProvider(prev) })

			shutdown, err := SetupTracing(context.Background(), TracingOptions{
				Endpoint:    "127.0.0.1:1",
				Insecure:    tc.insecure,
				SampleRatio: 1,
			})
			require.NoError(t, err)
			require.NotNil(t, shutdown)
			_, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider)
			require.True(t, ok, "enabled setup must install the SDK tracer provider globally")

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, shutdown(ctx))
		})
	}
}

// Out-of-range ratios must fail fast at startup instead of silently clamping
// (TraceIDRatioBased treats >=1 as always-sample and <=0 as never-sample).
func TestSetupTracingRejectsInvalidSampleRatio(t *testing.T) {
	for _, ratio := range []float64{-0.1, 1.5, math.NaN()} {
		prev := otel.GetTracerProvider()
		shutdown, err := SetupTracing(context.Background(), TracingOptions{
			Endpoint: "127.0.0.1:1", Insecure: true, SampleRatio: ratio,
		})
		require.Error(t, err, "ratio %v must be rejected", ratio)
		require.Nil(t, shutdown)
		require.Same(t, prev, otel.GetTracerProvider(), "rejected setup must leave the global provider in place")
	}
}

// The [0,1] boundaries are valid: 0 never samples, 1 always samples.
func TestSetupTracingSampleRatioBoundaries(t *testing.T) {
	for _, ratio := range []float64{0, 1} {
		prev := otel.GetTracerProvider()
		t.Cleanup(func() { otel.SetTracerProvider(prev) })
		shutdown, err := SetupTracing(context.Background(), TracingOptions{
			Endpoint: "127.0.0.1:1", Insecure: true, SampleRatio: ratio,
		})
		require.NoError(t, err, "ratio %v must be accepted", ratio)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		require.NoError(t, shutdown(ctx))
		cancel()
	}
}

func TestTracerEmitsSpans(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	_, span := Tracer().Start(context.Background(), "task.dispatch")
	span.SetAttributes(attribute.String("task.name", "t1"))
	span.End()

	ended := sr.Ended()
	require.Len(t, ended, 1)
	require.Equal(t, "task.dispatch", ended[0].Name())
	var found bool
	for _, kv := range ended[0].Attributes() {
		if kv.Key == "task.name" && kv.Value.AsString() == "t1" {
			found = true
		}
	}
	require.True(t, found)
}
