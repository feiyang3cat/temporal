package workflow

import (
	"testing"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/protorequire"
)

func TestUpdateQueryCache(t *testing.T) {
	t.Parallel()

	reported := &querypb.QueryCacheEntry{QueryType: "reported", Answer: payloads.EncodeString("reported")}
	newStateMachine := func(queries map[string]*querypb.WorkflowQuery) (*workflowTaskStateMachine, map[string]string) {
		ms := &MutableStateImpl{
			executionInfo: &persistencespb.WorkflowExecutionInfo{
				QueryCache: []*querypb.QueryCacheEntry{{QueryType: "old", Answer: payloads.EncodeString("old")}},
			},
			QueryRegistry: NewQueryRegistry(),
		}
		ids := make(map[string]string, len(queries))
		for name, query := range queries {
			id, _ := ms.QueryRegistry.BufferQuery(query)
			ids[name] = id
		}
		return newWorkflowTaskStateMachine(ms, metrics.NoopMetricsHandler), ids
	}
	answered := func(answer string) *querypb.WorkflowQueryResult {
		return &querypb.WorkflowQueryResult{ResultType: enumspb.QUERY_RESULT_TYPE_ANSWERED, Answer: payloads.EncodeString(answer)}
	}

	t.Run("replaces the previous entries", func(t *testing.T) {
		t.Parallel()
		m, _ := newStateMachine(nil)
		m.updateQueryCache(&workflowservice.RespondWorkflowTaskCompletedRequest{QueryCache: []*querypb.QueryCacheEntry{reported}})
		protorequire.ProtoSliceEqual(t, []*querypb.QueryCacheEntry{reported}, m.ms.executionInfo.GetQueryCache())
	})

	t.Run("empty report clears the entries", func(t *testing.T) {
		t.Parallel()
		m, _ := newStateMachine(nil)
		m.updateQueryCache(&workflowservice.RespondWorkflowTaskCompletedRequest{})
		require.Empty(t, m.ms.executionInfo.GetQueryCache())
	})

	t.Run("adds answers to buffered queries without arguments", func(t *testing.T) {
		t.Parallel()
		m, ids := newStateMachine(map[string]*querypb.WorkflowQuery{
			"no args":   {QueryType: "state"},
			"with args": {QueryType: "lookup", QueryArgs: payloads.EncodeString("key")},
			"failed":    {QueryType: "broken"},
			"reported":  {QueryType: "reported"},
		})
		m.updateQueryCache(&workflowservice.RespondWorkflowTaskCompletedRequest{
			QueryCache: []*querypb.QueryCacheEntry{reported},
			QueryResults: map[string]*querypb.WorkflowQueryResult{
				ids["no args"]:   answered("state"),
				ids["with args"]: answered("lookup"),
				ids["failed"]:    {ResultType: enumspb.QUERY_RESULT_TYPE_FAILED, ErrorMessage: "boom"},
				ids["reported"]:  answered("from query result"),
				"unknown-id":     answered("unknown"),
			},
		})
		protorequire.ProtoSliceEqual(t, []*querypb.QueryCacheEntry{
			reported,
			{QueryType: "state", Answer: payloads.EncodeString("state")},
		}, m.ms.executionInfo.GetQueryCache())
	})
}
