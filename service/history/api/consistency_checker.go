//go:generate mockgen -package $GOPACKAGE -source $GOFILE -destination consistency_checker_mock.go

package api

import (
	"context"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/history/consts"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/vclock"
	wcache "go.temporal.io/server/service/history/workflow/cache"
)

// TODO: rename to ExecutionConsistencyChecker
var _ WorkflowConsistencyChecker = (*WorkflowConsistencyCheckerImpl)(nil)

type (
	MutableStateConsistencyPredicate func(mutableState historyi.MutableState) bool

	// WorkflowPreConditionHandler runs under the workflow read lock and must not modify mutableState.
	WorkflowPreConditionHandler func(mutableState historyi.MutableState) any

	WorkflowConsistencyChecker interface {
		GetWorkflowCache() wcache.Cache
		GetCurrentWorkflowRunID(
			ctx context.Context,
			namespaceID string,
			workflowID string,
			lockPriority locks.Priority,
		) (string, error)
		GetWorkflowLease(
			ctx context.Context,
			reqClock *clockspb.VectorClock,
			workflowKey definition.WorkflowKey,
			lockPriority locks.Priority,
		) (WorkflowLease, error)

		GetWorkflowLeaseWithConsistencyCheck(
			ctx context.Context,
			reqClock *clockspb.VectorClock,
			consistencyPredicate MutableStateConsistencyPredicate,
			workflowKey definition.WorkflowKey,
			lockPriority locks.Priority,
		) (WorkflowLease, error)

		GetCurrentChasmRunID(
			ctx context.Context,
			namespaceID string,
			workflowID string,
			archetypeID chasm.ArchetypeID,
			lockPriority locks.Priority,
		) (string, error)

		GetChasmLease(
			ctx context.Context,
			reqClock *clockspb.VectorClock,
			workflowKey definition.WorkflowKey,
			archetypeID chasm.ArchetypeID,
			lockPriority locks.Priority,
		) (WorkflowLease, error)

		GetChasmLeaseWithConsistencyCheck(
			ctx context.Context,
			reqClock *clockspb.VectorClock,
			consistencyPredicate MutableStateConsistencyPredicate,
			workflowKey definition.WorkflowKey,
			archetypeID chasm.ArchetypeID,
			lockPriority locks.Priority,
		) (WorkflowLease, error)

		// TryGetWorkflowLease is GetWorkflowLease without waiting for the lock. It returns a nil lease
		// when the lock is held or has waiters, or when workflowKey has no run ID.
		TryGetWorkflowLease(
			ctx context.Context,
			reqClock *clockspb.VectorClock,
			workflowKey definition.WorkflowKey,
			archetypeID chasm.ArchetypeID,
		) (WorkflowLease, error)

		// GetWorkflowReadLease holds the workflow read lock: the lease must not modify the workflow context or
		// its mutable state. When consistencyPredicate fails, it reloads the state under the write lock instead.
		GetWorkflowReadLease(
			ctx context.Context,
			reqClock *clockspb.VectorClock,
			consistencyPredicate MutableStateConsistencyPredicate,
			workflowKey definition.WorkflowKey,
			archetypeID chasm.ArchetypeID,
		) (WorkflowLease, error)

		WorkflowPreConditionCheck(
			ctx context.Context,
			reqClock *clockspb.VectorClock,
			workflowKey definition.WorkflowKey,
			archetypeID chasm.ArchetypeID,
			handler WorkflowPreConditionHandler,
		) (any, error)
	}

	WorkflowConsistencyCheckerImpl struct {
		shardContext  historyi.ShardContext
		workflowCache wcache.Cache
	}
)

func NewWorkflowConsistencyChecker(
	shardContext historyi.ShardContext,
	workflowCache wcache.Cache,
) *WorkflowConsistencyCheckerImpl {
	return &WorkflowConsistencyCheckerImpl{
		shardContext:  shardContext,
		workflowCache: workflowCache,
	}
}

func (c *WorkflowConsistencyCheckerImpl) GetWorkflowCache() wcache.Cache {
	return c.workflowCache
}

func (c *WorkflowConsistencyCheckerImpl) GetCurrentWorkflowRunID(
	ctx context.Context,
	namespaceID string,
	workflowID string,
	lockPriority locks.Priority,
) (runID string, retErr error) {
	return wcache.GetCurrentRunID(
		ctx,
		c.shardContext,
		c.workflowCache,
		namespaceID,
		workflowID,
		chasm.WorkflowArchetypeID,
		lockPriority,
	)
}

func (c *WorkflowConsistencyCheckerImpl) GetWorkflowLease(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
	workflowKey definition.WorkflowKey,
	lockPriority locks.Priority,
) (WorkflowLease, error) {
	return c.getWorkflowLeaseImpl(ctx, reqClock, nil, workflowKey, chasm.WorkflowArchetypeID, lockPriority)
}

// The code below should be used when custom workflow state validation is required.
// If consistencyPredicate failed (thus detecting a stale workflow state)
// workflow state will be cleared, and mutable state will be reloaded.
func (c *WorkflowConsistencyCheckerImpl) GetWorkflowLeaseWithConsistencyCheck(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
	consistencyPredicate MutableStateConsistencyPredicate,
	workflowKey definition.WorkflowKey,
	lockPriority locks.Priority,
) (WorkflowLease, error) {
	return c.getWorkflowLeaseImpl(ctx, reqClock, consistencyPredicate, workflowKey, chasm.WorkflowArchetypeID, lockPriority)
}

func (c *WorkflowConsistencyCheckerImpl) GetCurrentChasmRunID(
	ctx context.Context,
	namespaceID string,
	workflowID string,
	archetypeID chasm.ArchetypeID,
	lockPriority locks.Priority,
) (runID string, retErr error) {
	return wcache.GetCurrentRunID(
		ctx,
		c.shardContext,
		c.workflowCache,
		namespaceID,
		workflowID,
		archetypeID,
		lockPriority,
	)
}

func (c *WorkflowConsistencyCheckerImpl) GetChasmLease(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
	workflowKey definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
	lockPriority locks.Priority,
) (WorkflowLease, error) {
	return c.getWorkflowLeaseImpl(ctx, reqClock, nil, workflowKey, archetypeID, lockPriority)
}

func (c *WorkflowConsistencyCheckerImpl) GetChasmLeaseWithConsistencyCheck(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
	consistencyPredicate MutableStateConsistencyPredicate,
	workflowKey definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
	lockPriority locks.Priority,
) (WorkflowLease, error) {
	return c.getWorkflowLeaseImpl(ctx, reqClock, consistencyPredicate, workflowKey, archetypeID, lockPriority)
}

// WorkflowPreConditionCheck lets an operation that takes the workflow lock end early from a read-only look
// at the mutable state, without waiting for the write lock. A non-nil result means the caller should end
// the request with it. It returns nil without running handler when handler is nil or workflowKey has no run ID.
func (c *WorkflowConsistencyCheckerImpl) WorkflowPreConditionCheck(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
	workflowKey definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
	handler WorkflowPreConditionHandler,
) (any, error) {
	if handler == nil || workflowKey.RunID == "" {
		return nil, nil
	}
	if err := c.clockConsistencyCheck(ctx, reqClock); err != nil {
		return nil, err
	}

	lease, err := c.getWorkflowReadLease(ctx, nil, workflowKey, archetypeID)
	if err != nil {
		return nil, err
	}
	release := lease.GetReleaseFn()
	defer release(nil)
	return handler(lease.GetMutableState()), nil
}

func (c *WorkflowConsistencyCheckerImpl) TryGetWorkflowLease(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
	workflowKey definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
) (WorkflowLease, error) {
	if workflowKey.RunID == "" {
		return nil, nil
	}
	if err := c.clockConsistencyCheck(ctx, reqClock); err != nil {
		return nil, err
	}

	wfContext, release, acquired, err := c.workflowCache.TryGetOrCreateChasmExecution(
		c.shardContext,
		namespace.ID(workflowKey.NamespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: workflowKey.WorkflowID,
			RunId:      workflowKey.RunID,
		},
		archetypeID,
		locks.PriorityHigh,
	)
	if err != nil || !acquired {
		return nil, err
	}

	mutableState, err := wfContext.LoadMutableState(ctx, c.shardContext)
	if err != nil {
		release(err)
		return nil, err
	}
	return NewWorkflowLease(wfContext, release, mutableState), nil
}

func (c *WorkflowConsistencyCheckerImpl) GetWorkflowReadLease(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
	consistencyPredicate MutableStateConsistencyPredicate,
	workflowKey definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
) (WorkflowLease, error) {
	if err := c.clockConsistencyCheck(ctx, reqClock); err != nil {
		return nil, err
	}
	getLease := func(key definition.WorkflowKey) (WorkflowLease, error) {
		return c.getWorkflowReadLease(ctx, consistencyPredicate, key, archetypeID)
	}
	if len(workflowKey.RunID) != 0 {
		return getLease(workflowKey)
	}
	return c.getCurrentWorkflowLease(
		ctx,
		workflowKey.NamespaceID,
		workflowKey.WorkflowID,
		archetypeID,
		locks.PriorityHigh,
		getLease,
	)
}

func (c *WorkflowConsistencyCheckerImpl) getWorkflowReadLease(
	ctx context.Context,
	consistencyPredicate MutableStateConsistencyPredicate,
	workflowKey definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
) (WorkflowLease, error) {
	wfContext, release, err := c.workflowCache.GetOrCreateChasmExecutionWithReadLock(
		ctx,
		c.shardContext,
		namespace.ID(workflowKey.NamespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: workflowKey.WorkflowID,
			RunId:      workflowKey.RunID,
		},
		archetypeID,
	)
	if err != nil {
		return nil, err
	}

	mutableState, err := wfContext.LoadMutableStateToCache(ctx, c.shardContext)
	if err != nil {
		release(err)
		return nil, err
	}
	if consistencyPredicate == nil || consistencyPredicate(mutableState) {
		return NewWorkflowLease(wfContext, release, mutableState), nil
	}
	release(nil)
	return c.getWorkflowLease(ctx, consistencyPredicate, workflowKey, archetypeID, locks.PriorityHigh)
}

func (c *WorkflowConsistencyCheckerImpl) getWorkflowLeaseImpl(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
	consistencyPredicate MutableStateConsistencyPredicate,
	workflowKey definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
	lockPriority locks.Priority,
) (WorkflowLease, error) {
	if err := c.clockConsistencyCheck(ctx, reqClock); err != nil {
		return nil, err
	}

	if len(workflowKey.RunID) != 0 {
		return c.getWorkflowLease(ctx, consistencyPredicate, workflowKey, archetypeID, lockPriority)
	}

	return c.getCurrentWorkflowLease(
		ctx,
		workflowKey.NamespaceID,
		workflowKey.WorkflowID,
		archetypeID,
		lockPriority,
		func(key definition.WorkflowKey) (WorkflowLease, error) {
			return c.getWorkflowLease(ctx, consistencyPredicate, key, archetypeID, lockPriority)
		},
	)
}

func (c *WorkflowConsistencyCheckerImpl) clockConsistencyCheck(
	ctx context.Context,
	reqClock *clockspb.VectorClock,
) error {
	if reqClock == nil {
		return nil
	}
	currentClock := c.shardContext.CurrentVectorClock()
	if !vclock.Comparable(reqClock, currentClock) {
		// request vector clock is not comparable with current shard vector clock
		return nil
	}

	cmpResult, err := vclock.Compare(reqClock, currentClock)
	if err != nil {
		return err
	}
	if cmpResult <= 0 {
		return nil
	}
	if err := c.shardContext.AssertOwnership(ctx); err != nil {
		return err
	}
	return serviceerror.NewInvalidArgument("invalid task token")
}

func (c *WorkflowConsistencyCheckerImpl) getCurrentWorkflowLease(
	ctx context.Context,
	namespaceID string,
	workflowID string,
	archetypeID chasm.ArchetypeID,
	lockPriority locks.Priority,
	getLease func(definition.WorkflowKey) (WorkflowLease, error),
) (WorkflowLease, error) {
	runID, err := c.GetCurrentChasmRunID(
		ctx,
		namespaceID,
		workflowID,
		archetypeID,
		lockPriority,
	)
	if err != nil {
		return nil, err
	}
	workflowLease, err := getLease(definition.NewWorkflowKey(namespaceID, workflowID, runID))

	if err != nil {
		return nil, err
	}
	if workflowLease.GetMutableState().IsWorkflowExecutionRunning() {
		return workflowLease, nil
	}

	currentRunID, err := c.GetCurrentChasmRunID(ctx, namespaceID, workflowID, archetypeID, lockPriority)

	if err != nil {
		workflowLease.GetReleaseFn()(err)
		return nil, err
	}
	if currentRunID == workflowLease.GetContext().GetWorkflowKey().RunID {
		return workflowLease, nil
	}

	workflowLease.GetReleaseFn()(nil)
	return nil, consts.ErrLocateCurrentWorkflowExecution
}

func (c *WorkflowConsistencyCheckerImpl) getWorkflowLease(
	ctx context.Context,
	consistencyPredicate MutableStateConsistencyPredicate,
	workflowKey definition.WorkflowKey,
	archetypeID chasm.ArchetypeID,
	lockPriority locks.Priority,
) (WorkflowLease, error) {

	wfContext, release, err := c.workflowCache.GetOrCreateChasmExecution(
		ctx,
		c.shardContext,
		namespace.ID(workflowKey.NamespaceID),
		&commonpb.WorkflowExecution{
			WorkflowId: workflowKey.WorkflowID,
			RunId:      workflowKey.RunID,
		},
		archetypeID,
		lockPriority,
	)
	if err != nil {
		return nil, err
	}

	mutableState, err := wfContext.LoadMutableState(ctx, c.shardContext)
	if err != nil {
		release(err)
		return nil, err
	}

	// if consistencyPredicate is nil we assume it is not needed
	if consistencyPredicate == nil || consistencyPredicate(mutableState) {
		return NewWorkflowLease(wfContext, release, mutableState), nil
	}
	wfContext.Clear()

	mutableState, err = wfContext.LoadMutableState(ctx, c.shardContext)
	if err != nil {
		release(err)
		return nil, err
	}
	return NewWorkflowLease(wfContext, release, mutableState), nil
}
