package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.uber.org/mock/gomock"
)

func TestGetAndUpdateWorkflowWithPreCondition(t *testing.T) {
	ctx := context.Background()
	workflowKey := definition.NewWorkflowKey("namespace-id", "workflow-id", "run-id")
	preCondition := func(historyi.MutableState) any { return nil }

	t.Run("free lock runs the action without the precondition", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		checker := NewMockWorkflowConsistencyChecker(ctrl)
		wfContext := historyi.NewMockWorkflowContext(ctrl)
		mutableState := historyi.NewMockMutableState(ctrl)
		released := false
		checker.EXPECT().TryGetWorkflowLease(ctx, nil, workflowKey, chasm.WorkflowArchetypeID).
			Return(NewWorkflowLease(wfContext, func(error) { released = true }, mutableState), nil)

		actionRan := false
		result, err := GetAndUpdateWorkflowWithPreCondition(ctx, nil, workflowKey,
			func(historyi.MutableState) any {
				require.FailNow(t, "precondition must not run")
				return nil
			},
			func(WorkflowLease) (*UpdateWorkflowAction, error) {
				actionRan = true
				return &UpdateWorkflowAction{Noop: true}, nil
			}, nil, nil, checker)
		require.NoError(t, err)
		require.Nil(t, result)
		require.True(t, actionRan)
		require.True(t, released)
	})

	t.Run("result skips the write lock", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		checker := NewMockWorkflowConsistencyChecker(ctrl)
		checker.EXPECT().TryGetWorkflowLease(ctx, nil, workflowKey, chasm.WorkflowArchetypeID).Return(nil, nil)
		checker.EXPECT().WorkflowPreConditionCheck(ctx, nil, workflowKey, chasm.WorkflowArchetypeID, gomock.Any()).
			Return("rejected", nil)

		result, err := GetAndUpdateWorkflowWithPreCondition(ctx, nil, workflowKey, preCondition,
			func(WorkflowLease) (*UpdateWorkflowAction, error) {
				require.FailNow(t, "action must not run")
				return nil, nil
			}, nil, nil, checker)
		require.NoError(t, err)
		require.Equal(t, "rejected", result)
	})

	t.Run("busy lock and nil result runs the action", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		checker := NewMockWorkflowConsistencyChecker(ctrl)
		wfContext := historyi.NewMockWorkflowContext(ctrl)
		mutableState := historyi.NewMockMutableState(ctrl)
		released := false
		checker.EXPECT().TryGetWorkflowLease(ctx, nil, workflowKey, chasm.WorkflowArchetypeID).Return(nil, nil)
		checker.EXPECT().WorkflowPreConditionCheck(ctx, nil, workflowKey, chasm.WorkflowArchetypeID, gomock.Any()).
			Return(nil, nil)
		checker.EXPECT().GetWorkflowLease(ctx, nil, workflowKey, locks.PriorityHigh).
			Return(NewWorkflowLease(wfContext, func(error) { released = true }, mutableState), nil)

		actionRan := false
		result, err := GetAndUpdateWorkflowWithPreCondition(ctx, nil, workflowKey, preCondition,
			func(WorkflowLease) (*UpdateWorkflowAction, error) {
				actionRan = true
				return &UpdateWorkflowAction{Noop: true}, nil
			}, nil, nil, checker)
		require.NoError(t, err)
		require.Nil(t, result)
		require.True(t, actionRan)
		require.True(t, released)
	})
}
