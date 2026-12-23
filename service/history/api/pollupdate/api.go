package pollupdate

import (
	"context"

	commonpb "go.temporal.io/api/common/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/api"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/workflow/update"
)

func Invoke(
	ctx context.Context,
	req *historyservice.PollWorkflowExecutionUpdateRequest,
	shardContext historyi.ShardContext,
	ctxLookup api.WorkflowConsistencyChecker,
) (*historyservice.PollWorkflowExecutionUpdateResponse, error) {
	waitStage := req.GetRequest().GetWaitPolicy().GetLifecycleStage()
	updateRef := req.GetRequest().GetUpdateRef()
	wfexec := updateRef.GetWorkflowExecution()
	workflowKey := definition.NewWorkflowKey(req.GetNamespaceId(), wfexec.GetWorkflowId(), wfexec.GetRunId())
	found, err := findUpdateUnderReadLock(ctx, ctxLookup, workflowKey, updateRef.GetUpdateId())
	if err == nil && found == nil {
		found, err = findUpdate(ctx, ctxLookup, workflowKey, updateRef.GetUpdateId())
	}
	if err != nil {
		return nil, err
	}
	upd := found.update
	if upd == nil {
		return nil, serviceerror.NewNotFoundf("update %q not found", updateRef.GetUpdateId())
	}

	namespaceID := namespace.ID(req.GetNamespaceId())
	ns, err := shardContext.GetNamespaceRegistry().GetNamespaceByID(namespaceID)
	if err != nil {
		return nil, err
	}
	softTimeout := shardContext.GetConfig().LongPollExpirationInterval(ns.Name().String())
	// If the long-poll times out due to softTimeout
	// then return a non-error empty response with actual reached stage.
	status, err := upd.WaitLifecycleStage(ctx, waitStage, softTimeout)
	if err != nil {
		return nil, err
	}

	return &historyservice.PollWorkflowExecutionUpdateResponse{
		Response: &workflowservice.PollWorkflowExecutionUpdateResponse{
			Outcome: status.Outcome,
			Stage:   status.Stage,
			UpdateRef: &updatepb.UpdateRef{
				WorkflowExecution: &commonpb.WorkflowExecution{
					WorkflowId: found.workflowKey.WorkflowID,
					RunId:      found.workflowKey.RunID,
				},
				UpdateId: updateRef.UpdateId,
			},
			PropagatedNexusSerializationContext: found.nexusSerializationContext,
		},
	}, nil
}

type foundUpdate struct {
	workflowKey               definition.WorkflowKey
	update                    *update.Update
	nexusSerializationContext *nexuspb.PropagatedSerializationContext
}

// findUpdateUnderReadLock returns nil when the update registry is not loaded: creating it needs the write lock.
func findUpdateUnderReadLock(
	ctx context.Context,
	ctxLookup api.WorkflowConsistencyChecker,
	workflowKey definition.WorkflowKey,
	updateID string,
) (_ *foundUpdate, retErr error) {
	workflowLease, err := ctxLookup.GetWorkflowReadLease(ctx, nil, nil, workflowKey, chasm.WorkflowArchetypeID)
	if err != nil {
		return nil, err
	}
	defer func() { workflowLease.GetReleaseFn()(retErr) }()

	wfCtx := workflowLease.GetContext()
	registry, err := wfCtx.LoadedUpdateRegistry(ctx)
	if err != nil || registry == nil {
		return nil, err
	}
	return findInRegistry(ctx, wfCtx, registry, updateID), nil
}

func findUpdate(
	ctx context.Context,
	ctxLookup api.WorkflowConsistencyChecker,
	workflowKey definition.WorkflowKey,
	updateID string,
) (*foundUpdate, error) {
	workflowLease, err := ctxLookup.GetWorkflowLease(ctx, nil, workflowKey, locks.PriorityHigh)
	if err != nil {
		return nil, err
	}
	release := workflowLease.GetReleaseFn()
	defer release(nil)

	wfCtx := workflowLease.GetContext()
	return findInRegistry(ctx, wfCtx, wfCtx.UpdateRegistry(ctx), updateID), nil
}

func findInRegistry(
	ctx context.Context,
	wfCtx historyi.WorkflowContext,
	registry update.Registry,
	updateID string,
) *foundUpdate {
	found := &foundUpdate{workflowKey: wfCtx.GetWorkflowKey()}
	if upd := registry.Find(ctx, updateID); upd != nil {
		found.update = upd
		// Read while holding the workflow lease.
		found.nexusSerializationContext = common.CloneProto(upd.NexusSerializationContext())
	}
	return found
}
