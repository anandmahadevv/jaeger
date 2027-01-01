// Copyright (c) 2027 The Jaeger Authors.
// SPDX-License-Identifier: Apache-2.0

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/jaegertracing/jaeger/internal/storage/v2/api/tracestore"
)

func TestCassandraTagMatchOutsideOperationLimit(t *testing.T) {
	SkipUnlessEnv(t, StorageCassandra)
	s := newCassandraStorageIntegration()
	s.initializeCassandra(t)
	t.Cleanup(func() { s.cleanUp(t) })

	ctx := context.Background()
	start := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	service := "checkout-" + uuid.NewString()
	target := pcommon.TraceID(uuid.New())
	for i := range 4 {
		traceID := pcommon.TraceID(uuid.New())
		traces := ptrace.NewTraces()
		resource := traces.ResourceSpans().AppendEmpty()
		resource.Resource().Attributes().PutStr("service.name", service)
		span := resource.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.SetSpanID(pcommon.SpanID{7: 1})
		span.SetName("pay")
		when := start.Add(time.Duration(i+1) * time.Minute)
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(when))
		span.SetEndTimestamp(pcommon.NewTimestampFromTime(when.Add(time.Second)))
		if i == 0 {
			traceID = target
			span.Attributes().PutStr("debug", "target")
		}
		span.SetTraceID(traceID)
		require.NoError(t, s.TraceWriter.WriteTraces(ctx, traces))
	}

	query := tracestore.TraceQueryParams{
		ServiceName: service, OperationName: "pay", SearchDepth: 1,
		StartTimeMin: start, StartTimeMax: start.Add(time.Hour), Attributes: pcommon.NewMap(),
	}
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		ids, _, err := s.findTraceIDs(ctx, query)
		require.NoError(collect, err)
		require.Len(collect, ids, 1)
		require.NotEqual(collect, target, ids[0])
	}, 15*time.Second, 100*time.Millisecond)
	query.Attributes.PutStr("debug", "target")
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		ids, _, err := s.findTraceIDs(ctx, query)
		require.NoError(collect, err)
		require.Equal(collect, []pcommon.TraceID{target}, ids)
	}, 15*time.Second, 100*time.Millisecond)
}
