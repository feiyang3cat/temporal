package requestcancelworkflow

import (
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

func TestCheckCancelRequest(t *testing.T) {
	t.Parallel()

	parent := &commonpb.WorkflowExecution{WorkflowId: "parent-workflow-id", RunId: "parent-run-id"}
	for _, tc := range []struct {
		name                string
		running             bool
		cancelRequested     bool
		firstExecutionRunID string
		childWorkflowOnly   bool
		parentExecution     *commonpb.WorkflowExecution
		wantAlreadyDone     bool
		wantErr             error
	}{
		{name: "closed workflow", wantAlreadyDone: true},
		{name: "running workflow", running: true},
		{name: "cancel already requested", running: true, cancelRequested: true, wantAlreadyDone: true},
		{name: "first execution run ID mismatch", running: true, firstExecutionRunID: "other-run-id", wantErr: consts.ErrWorkflowExecutionNotFound},
		{name: "first execution run ID match", running: true, firstExecutionRunID: "first-run-id"},
		{
			name:              "parent mismatch",
			running:           true,
			childWorkflowOnly: true,
			parentExecution:   &commonpb.WorkflowExecution{WorkflowId: "other-workflow-id", RunId: "parent-run-id"},
			wantErr:           consts.ErrWorkflowParent,
		},
		{name: "parent match", running: true, childWorkflowOnly: true, parentExecution: parent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mutableState := historyi.NewMockMutableState(gomock.NewController(t))
			mutableState.EXPECT().IsWorkflowExecutionRunning().Return(tc.running).AnyTimes()
			mutableState.EXPECT().IsCancelRequested().Return(tc.cancelRequested).AnyTimes()
			mutableState.EXPECT().GetExecutionInfo().Return(&persistencespb.WorkflowExecutionInfo{
				FirstExecutionRunId: "first-run-id",
				ParentWorkflowId:    parent.GetWorkflowId(),
				ParentRunId:         parent.GetRunId(),
			}).AnyTimes()

			alreadyDone, err := checkCancelRequest(mutableState, tc.firstExecutionRunID, tc.childWorkflowOnly, tc.parentExecution)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantAlreadyDone, alreadyDone)
		})
	}
}
