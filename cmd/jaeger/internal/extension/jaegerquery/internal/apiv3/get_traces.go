// Copyright (c) 2026 The Jaeger Authors.
// SPDX-License-Identifier: Apache-2.0

package apiv3

import (
	"fmt"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jaegertracing/jaeger-idl/model/v1"
	"github.com/jaegertracing/jaeger/cmd/jaeger/internal/extension/jaegerquery/querysvc"
	"github.com/jaegertracing/jaeger/internal/jptrace"
	"github.com/jaegertracing/jaeger/internal/proto/api_v3"
	"github.com/jaegertracing/jaeger/internal/storage/v2/api/tracestore"
	"github.com/jaegertracing/jaeger/internal/storage/v2/v1adapter"
)

// GetTraces implements api_v3.QueryServiceServer's GetTraces
func (h *Handler) GetTraces(request *api_v3.GetTracesRequest, stream api_v3.QueryService_GetTracesServer) error {
	params, err := getTraceParams(request, h.MaxTraceIDsPerQuery)
	if err != nil {
		return asStatusError(err)
	}
	traceFound := false
	for chunks, err := range h.QueryService.GetTraces(stream.Context(), params) {
		if err != nil {
			return asStatusError(err)
		}
		traceFound = true
		if err := stream.Send(&api_v3.GetTracesResponse{Chunks: toProtoTraceChunks(chunks)}); err != nil {
			return err
		}
	}
	if !traceFound {
		return status.Error(codes.NotFound, "no trace found")
	}
	return nil
}

// getTraceParams refuses a list of trace IDs that is empty, is longer than maxTraceIDsPerQuery, or
// contains a trace ID twice. The IDs are compared after they are parsed, because a 64-bit ID and
// the same ID padded to 128 bits are one ID.
func getTraceParams(request *api_v3.GetTracesRequest, maxTraceIDsPerQuery int) (querysvc.GetTraceParams, error) {
	requestedTraceIDs := request.GetTraceIds()
	if len(requestedTraceIDs) == 0 {
		return querysvc.GetTraceParams{}, fmt.Errorf("%w: the request contains no trace IDs", tracestore.ErrInvalidQuery)
	}
	if len(requestedTraceIDs) > maxTraceIDsPerQuery {
		return querysvc.GetTraceParams{}, fmt.Errorf("%w: the request contains %d trace IDs, and the limit is %d",
			tracestore.ErrInvalidQuery, len(requestedTraceIDs), maxTraceIDsPerQuery)
	}
	traceIDs := make([]tracestore.GetTraceParams, len(requestedTraceIDs))
	uniqueTraceIDs := make(map[pcommon.TraceID]struct{}, len(requestedTraceIDs))
	for i, params := range requestedTraceIDs {
		v1TraceID, err := model.TraceIDFromString(params.GetTraceId())
		if err != nil {
			return querysvc.GetTraceParams{}, fmt.Errorf("%w: malformed trace ID: %w", tracestore.ErrInvalidQuery, err)
		}
		traceID := v1adapter.FromV1TraceID(v1TraceID)
		if _, isRepeated := uniqueTraceIDs[traceID]; isRepeated {
			return querysvc.GetTraceParams{}, fmt.Errorf("%w: the request contains the trace ID %q more than once",
				tracestore.ErrInvalidQuery, params.GetTraceId())
		}
		uniqueTraceIDs[traceID] = struct{}{}
		traceIDs[i] = tracestore.GetTraceParams{
			TraceID: traceID,
			Start:   params.GetStartTimeHint(),
			End:     params.GetEndTimeHint(),
		}
	}
	return querysvc.GetTraceParams{
		TraceIDs:         traceIDs,
		RawTraces:        request.GetRawTraces(),
		MaxSpansPerTrace: int(request.GetMaxSpansPerTrace()),
	}, nil
}

func toProtoTraceChunks(chunks []tracestore.TraceChunk) []*api_v3.TraceChunk {
	out := make([]*api_v3.TraceChunk, len(chunks))
	for i, chunk := range chunks {
		spans := jptrace.TracesData(chunk.Spans)
		out[i] = &api_v3.TraceChunk{
			TraceId:   chunk.TraceID[:],
			Spans:     &spans,
			Truncated: chunk.Truncated,
		}
	}
	return out
}
