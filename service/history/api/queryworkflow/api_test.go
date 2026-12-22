package queryworkflow

import (
	"testing"

	"github.com/stretchr/testify/require"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/protorequire"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

func TestCachedQueryResponse(t *testing.T) {
	t.Parallel()

	answer := payloads.EncodeString("answer")
	queryCache := []*querypb.QueryCacheEntry{{QueryType: "state", Answer: answer}}
	for _, tc := range []struct {
		name       string
		query      *querypb.WorkflowQuery
		wantAnswer bool
	}{
		{name: "hit", query: &querypb.WorkflowQuery{QueryType: "state"}, wantAnswer: true},
		{name: "query type miss", query: &querypb.WorkflowQuery{QueryType: "other"}},
		{name: "query with args", query: &querypb.WorkflowQuery{QueryType: "state", QueryArgs: payloads.EncodeString("arg")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mutableState := historyi.NewMockMutableState(gomock.NewController(t))
			mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{QueryCache: queryCache}).AnyTimes()

			resp := cachedQueryResponse(&workflowservice.QueryWorkflowRequest{Query: tc.query}, mutableState)
			if !tc.wantAnswer {
				require.Nil(t, resp)
				return
			}
			protorequire.ProtoEqual(t, answer, resp.GetResponse().GetQueryResult())
		})
	}
}
