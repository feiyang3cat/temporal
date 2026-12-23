package signalworkflow

import (
	"context"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
)

func Invoke(
	ctx context.Context,
	req *historyservice.SignalWorkflowExecutionRequest,
	shard historyi.ShardContext,
	workflowConsistencyChecker api.WorkflowConsistencyChecker,
) (resp *historyservice.SignalWorkflowExecutionResponse, retError error) {
	namespaceEntry, err := api.GetActiveNamespace(shard, namespace.ID(req.GetNamespaceId()), req.SignalRequest.WorkflowExecution.WorkflowId)
	if err != nil {
		return nil, err
	}
	namespaceID := namespaceEntry.ID()

	request := req.SignalRequest
	externalWorkflowExecution := req.ExternalWorkflowExecution
	childWorkflowOnly := req.GetChildWorkflowOnly()

	checkRequest := func(ms historyi.MutableState, validateSignal func() error) (bool, error) {
		return checkSignalRequest(shard, namespaceID, ms, request, childWorkflowOnly, externalWorkflowExecution, validateSignal)
	}

	// Capture the currently-running workflow's runID from mutableState via our closure,
	// in case the caller didn't pin the signal to a specific runID.
	var runID string
	result, err := api.GetAndUpdateWorkflowWithPreCondition(
		ctx,
		nil,
		definition.NewWorkflowKey(
			namespaceID.String(),
			request.WorkflowExecution.WorkflowId,
			request.WorkflowExecution.RunId,
		),
		func(mutableState historyi.MutableState) any {
			deduplicated, err := checkRequest(mutableState, func() error {
				return api.ValidateSignalAgainstMutableState(shard, mutableState)
			})
			if err != nil {
				return err
			}
			if deduplicated {
				return newSignalResponse(request, mutableState.GetExecutionState().GetRunId())
			}
			return nil
		},
		func(workflowLease api.WorkflowLease) (*api.UpdateWorkflowAction, error) {
			mutableState := workflowLease.GetMutableState()
			runID = mutableState.GetExecutionState().GetRunId()
			deduplicated, err := checkRequest(mutableState, func() error {
				return api.ValidateSignal(
					ctx,
					shard,
					mutableState,
					request.GetInput().Size(),
					request.GetHeader().Size(),
					"SignalWorkflowExecution",
				)
			})
			if err != nil {
				// in-memory mutable state is still clean, release the lock with nil error to prevent
				// clearing and reloading mutable state
				workflowLease.GetReleaseFn()(nil)
				return nil, err
			}
			if deduplicated {
				return &api.UpdateWorkflowAction{
					Noop:               true,
					CreateWorkflowTask: false,
				}, nil
			}

			// Do not create workflow task when the workflow has first workflow task backoff and execution is not started yet
			createWorkflowTask := !mutableState.IsWorkflowPendingOnWorkflowTaskBackoff()

			if request.GetRequestId() != "" {
				mutableState.AddSignalRequested(request.GetRequestId())
			}
			_, err = mutableState.AddWorkflowExecutionSignaledEvent(
				request.GetSignalName(),
				request.GetInput(),
				request.GetIdentity(),
				request.GetHeader(),
				externalWorkflowExecution,
				request.GetRequestId(),
				request.GetLinks(),
			)
			if err != nil {
				return nil, err
			}

			return &api.UpdateWorkflowAction{
				Noop:               false,
				CreateWorkflowTask: createWorkflowTask,
			}, nil
		},
		nil,
		shard,
		workflowConsistencyChecker,
	)
	if err != nil {
		return nil, err
	}
	switch result := result.(type) {
	case nil:
	case error:
		return nil, result
	case *historyservice.SignalWorkflowExecutionResponse:
		return result, nil
	default:
		return nil, serviceerror.NewInternalf("unexpected signal precondition result %T", result)
	}
	return newSignalResponse(request, runID), nil
}

func newSignalResponse(
	request *workflowservice.SignalWorkflowExecutionRequest,
	runID string,
) *historyservice.SignalWorkflowExecutionResponse {
	return &historyservice.SignalWorkflowExecutionResponse{
		Link: api.GenerateRequestIDRefLink(
			request.GetNamespace(),
			request.GetWorkflowExecution().GetWorkflowId(),
			runID,
			request.GetRequestId(),
			enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED,
		),
	}
}

func checkSignalRequest(
	shard historyi.ShardContext,
	namespaceID namespace.ID,
	mutableState historyi.MutableState,
	request *workflowservice.SignalWorkflowExecutionRequest,
	childWorkflowOnly bool,
	externalWorkflowExecution *commonpb.WorkflowExecution,
	validateSignal func() error,
) (deduplicated bool, _ error) {
	if request.GetRequestId() != "" && mutableState.IsSignalRequested(request.GetRequestId()) {
		if len(request.GetLinks()) > 0 {
			shard.GetThrottledLogger().Info("Signal deduplicated by request ID, links on this request not attached.",
				tag.WorkflowNamespace(request.GetNamespace()),
				tag.WorkflowNamespaceID(namespaceID.String()),
				tag.WorkflowID(request.GetWorkflowExecution().GetWorkflowId()),
				tag.WorkflowRunID(mutableState.GetExecutionState().GetRunId()),
				tag.RequestID(request.GetRequestId()),
				tag.Int("link-count", len(request.GetLinks())))
		}
		return true, nil
	}
	if !mutableState.IsWorkflowExecutionRunning() {
		return false, consts.ErrWorkflowCompleted
	}
	if err := validateSignal(); err != nil {
		return false, err
	}
	if childWorkflowOnly {
		executionInfo := mutableState.GetExecutionInfo()
		if externalWorkflowExecution.GetWorkflowId() != executionInfo.ParentWorkflowId ||
			externalWorkflowExecution.GetRunId() != executionInfo.ParentRunId {
			return false, consts.ErrWorkflowParent
		}
	}
	return false, nil
}
