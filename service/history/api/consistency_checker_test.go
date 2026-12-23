package api

import (
	"context"
	"math/rand"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/locks"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/vclock"
	wcache "go.temporal.io/server/service/history/workflow/cache"
	"go.uber.org/mock/gomock"
)

type (
	workflowConsistencyCheckerSuite struct {
		suite.Suite
		*require.Assertions

		controller    *gomock.Controller
		shardContext  *historyi.MockShardContext
		workflowCache *wcache.MockCache
		config        *configs.Config

		shardID      int32
		namespaceID  string
		workflowID   string
		currentRunID string

		checker *WorkflowConsistencyCheckerImpl
	}
)

func TestWorkflowConsistencyCheckerSuite(t *testing.T) {
	s := new(workflowConsistencyCheckerSuite)
	suite.Run(t, s)
}

func (s *workflowConsistencyCheckerSuite) SetupSuite() {
}

func (s *workflowConsistencyCheckerSuite) TearDownSuite() {
}

func (s *workflowConsistencyCheckerSuite) SetupTest() {
	s.Assertions = require.New(s.T())

	s.controller = gomock.NewController(s.T())
	s.shardContext = historyi.NewMockShardContext(s.controller)
	s.workflowCache = wcache.NewMockCache(s.controller)
	s.config = tests.NewDynamicConfig()

	s.shardID = rand.Int31()
	s.namespaceID = uuid.New().String()
	s.workflowID = uuid.New().String()
	s.currentRunID = uuid.New().String()

	s.shardContext.EXPECT().GetShardID().Return(s.shardID).AnyTimes()
	s.shardContext.EXPECT().GetConfig().Return(s.config).AnyTimes()

	s.checker = NewWorkflowConsistencyChecker(s.shardContext, s.workflowCache)
}

func (s *workflowConsistencyCheckerSuite) TearDownTest() {
	s.controller.Finish()
}

func (s *workflowConsistencyCheckerSuite) TestGetWorkflowContextValidatedByCheck_Success_PassCheck() {
	ctx := context.Background()

	wfContext := historyi.NewMockWorkflowContext(s.controller)
	mutableState := historyi.NewMockMutableState(s.controller)
	released := false
	releaseFn := func(err error) { released = true }

	s.workflowCache.EXPECT().GetOrCreateChasmExecution(
		ctx,
		s.shardContext,
		namespace.ID(s.namespaceID),
		protomock.Eq(&commonpb.WorkflowExecution{
			WorkflowId: s.workflowID,
			RunId:      s.currentRunID,
		}),
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(wfContext, releaseFn, nil)
	wfContext.EXPECT().LoadMutableState(ctx, s.shardContext).Return(mutableState, nil)

	workflowLease, err := s.checker.GetWorkflowLease(
		ctx, nil,
		definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID),
		locks.PriorityHigh,
	)
	s.NoError(err)
	s.Equal(mutableState, workflowLease.GetMutableState())
	s.False(released)
}
func (s *workflowConsistencyCheckerSuite) TestWorkflowPreConditionCheck() {
	ctx := context.Background()
	workflowKey := definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID)
	execution := &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.currentRunID}
	handlerResult := "reject"

	s.Run("nil handler", func() {
		result, err := s.checker.WorkflowPreConditionCheck(ctx, nil, workflowKey, chasm.WorkflowArchetypeID, nil)
		s.NoError(err)
		s.Nil(result)
	})

	s.Run("no run ID", func() {
		noRunKey := definition.NewWorkflowKey(s.namespaceID, s.workflowID, "")
		result, err := s.checker.WorkflowPreConditionCheck(ctx, nil, noRunKey, chasm.WorkflowArchetypeID, func(historyi.MutableState) any {
			s.Fail("handler must not run")
			return nil
		})
		s.NoError(err)
		s.Nil(result)
	})

	s.Run("runs handler under read lock", func() {
		wfContext := historyi.NewMockWorkflowContext(s.controller)
		mutableState := historyi.NewMockMutableState(s.controller)
		released := false
		s.workflowCache.EXPECT().GetOrCreateChasmExecutionWithReadLock(
			ctx, s.shardContext, namespace.ID(s.namespaceID), protomock.Eq(execution), chasm.WorkflowArchetypeID,
		).Return(wfContext, func(error) { released = true }, nil)
		wfContext.EXPECT().LoadMutableStateToCache(ctx, s.shardContext).Return(mutableState, nil)

		result, err := s.checker.WorkflowPreConditionCheck(ctx, nil, workflowKey, chasm.WorkflowArchetypeID, func(ms historyi.MutableState) any {
			s.Same(mutableState, ms)
			s.False(released)
			return handlerResult
		})
		s.NoError(err)
		s.Equal(handlerResult, result)
		s.True(released)
	})

	s.Run("lock error", func() {
		lockErr := serviceerror.NewResourceExhausted(0, "busy")
		s.workflowCache.EXPECT().GetOrCreateChasmExecutionWithReadLock(
			ctx, s.shardContext, namespace.ID(s.namespaceID), protomock.Eq(execution), chasm.WorkflowArchetypeID,
		).Return(nil, nil, lockErr)

		result, err := s.checker.WorkflowPreConditionCheck(ctx, nil, workflowKey, chasm.WorkflowArchetypeID, func(historyi.MutableState) any {
			s.Fail("handler must not run")
			return nil
		})
		s.ErrorIs(err, lockErr)
		s.Nil(result)
	})

	s.Run("load error", func() {
		wfContext := historyi.NewMockWorkflowContext(s.controller)
		loadErr := serviceerror.NewNotFound("not found")
		released := false
		s.workflowCache.EXPECT().GetOrCreateChasmExecutionWithReadLock(
			ctx, s.shardContext, namespace.ID(s.namespaceID), protomock.Eq(execution), chasm.WorkflowArchetypeID,
		).Return(wfContext, func(error) { released = true }, nil)
		wfContext.EXPECT().LoadMutableStateToCache(ctx, s.shardContext).Return(nil, loadErr)

		result, err := s.checker.WorkflowPreConditionCheck(ctx, nil, workflowKey, chasm.WorkflowArchetypeID, func(historyi.MutableState) any {
			s.Fail("handler must not run")
			return nil
		})
		s.ErrorIs(err, loadErr)
		s.Nil(result)
		s.True(released)
	})
}

func (s *workflowConsistencyCheckerSuite) TestTryGetWorkflowLease() {
	ctx := context.Background()
	workflowKey := definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID)
	execution := &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.currentRunID}

	s.Run("no run ID", func() {
		lease, err := s.checker.TryGetWorkflowLease(
			ctx, nil, definition.NewWorkflowKey(s.namespaceID, s.workflowID, ""), chasm.WorkflowArchetypeID,
		)
		s.NoError(err)
		s.Nil(lease)
	})

	s.Run("lock held", func() {
		s.workflowCache.EXPECT().TryGetOrCreateChasmExecution(
			s.shardContext, namespace.ID(s.namespaceID), protomock.Eq(execution), chasm.WorkflowArchetypeID, locks.PriorityHigh,
		).Return(nil, nil, false, nil)

		lease, err := s.checker.TryGetWorkflowLease(ctx, nil, workflowKey, chasm.WorkflowArchetypeID)
		s.NoError(err)
		s.Nil(lease)
	})

	s.Run("lock free", func() {
		wfContext := historyi.NewMockWorkflowContext(s.controller)
		mutableState := historyi.NewMockMutableState(s.controller)
		released := false
		s.workflowCache.EXPECT().TryGetOrCreateChasmExecution(
			s.shardContext, namespace.ID(s.namespaceID), protomock.Eq(execution), chasm.WorkflowArchetypeID, locks.PriorityHigh,
		).Return(wfContext, func(error) { released = true }, true, nil)
		wfContext.EXPECT().LoadMutableState(ctx, s.shardContext).Return(mutableState, nil)

		lease, err := s.checker.TryGetWorkflowLease(ctx, nil, workflowKey, chasm.WorkflowArchetypeID)
		s.NoError(err)
		s.Same(mutableState, lease.GetMutableState())
		s.False(released)
	})

	s.Run("load error releases the lock", func() {
		wfContext := historyi.NewMockWorkflowContext(s.controller)
		loadErr := serviceerror.NewNotFound("not found")
		var releaseErr error
		s.workflowCache.EXPECT().TryGetOrCreateChasmExecution(
			s.shardContext, namespace.ID(s.namespaceID), protomock.Eq(execution), chasm.WorkflowArchetypeID, locks.PriorityHigh,
		).Return(wfContext, func(err error) { releaseErr = err }, true, nil)
		wfContext.EXPECT().LoadMutableState(ctx, s.shardContext).Return(nil, loadErr)

		lease, err := s.checker.TryGetWorkflowLease(ctx, nil, workflowKey, chasm.WorkflowArchetypeID)
		s.ErrorIs(err, loadErr)
		s.Nil(lease)
		s.ErrorIs(releaseErr, loadErr)
	})
}

func (s *workflowConsistencyCheckerSuite) TestGetWorkflowReadLease() {
	ctx := context.Background()
	workflowKey := definition.NewWorkflowKey(s.namespaceID, s.workflowID, s.currentRunID)
	execution := &commonpb.WorkflowExecution{WorkflowId: s.workflowID, RunId: s.currentRunID}

	expectReadLock := func(wfContext historyi.WorkflowContext, released *bool) {
		s.workflowCache.EXPECT().GetOrCreateChasmExecutionWithReadLock(
			ctx, s.shardContext, namespace.ID(s.namespaceID), protomock.Eq(execution), chasm.WorkflowArchetypeID,
		).Return(wfContext, func(error) { *released = true }, nil)
	}

	s.Run("predicate passes", func() {
		wfContext := historyi.NewMockWorkflowContext(s.controller)
		mutableState := historyi.NewMockMutableState(s.controller)
		released := false
		expectReadLock(wfContext, &released)
		wfContext.EXPECT().LoadMutableStateToCache(ctx, s.shardContext).Return(mutableState, nil)

		lease, err := s.checker.GetWorkflowReadLease(
			ctx, nil, func(historyi.MutableState) bool { return true }, workflowKey, chasm.WorkflowArchetypeID,
		)
		s.NoError(err)
		s.Same(mutableState, lease.GetMutableState())
		s.False(released)
	})

	s.Run("predicate fails reloads under the write lock", func() {
		wfContext := historyi.NewMockWorkflowContext(s.controller)
		staleState := historyi.NewMockMutableState(s.controller)
		reloadedState := historyi.NewMockMutableState(s.controller)
		readReleased := false
		expectReadLock(wfContext, &readReleased)
		wfContext.EXPECT().LoadMutableStateToCache(ctx, s.shardContext).Return(staleState, nil)
		s.workflowCache.EXPECT().GetOrCreateChasmExecution(
			ctx, s.shardContext, namespace.ID(s.namespaceID), protomock.Eq(execution), chasm.WorkflowArchetypeID, locks.PriorityHigh,
		).Return(wfContext, func(error) {}, nil)
		gomock.InOrder(
			wfContext.EXPECT().LoadMutableState(ctx, s.shardContext).Return(staleState, nil),
			wfContext.EXPECT().Clear(),
			wfContext.EXPECT().LoadMutableState(ctx, s.shardContext).Return(reloadedState, nil),
		)

		lease, err := s.checker.GetWorkflowReadLease(
			ctx,
			nil,
			func(ms historyi.MutableState) bool { return ms == reloadedState },
			workflowKey,
			chasm.WorkflowArchetypeID,
		)
		s.NoError(err)
		s.Same(reloadedState, lease.GetMutableState())
		s.True(readReleased)
	})

	s.Run("no run ID reads the current run", func() {
		wfContext := historyi.NewMockWorkflowContext(s.controller)
		mutableState := historyi.NewMockMutableState(s.controller)
		released := false
		s.workflowCache.EXPECT().GetOrCreateCurrentExecution(
			ctx, s.shardContext, namespace.ID(s.namespaceID), s.workflowID, chasm.WorkflowArchetypeID, locks.PriorityHigh,
		).Return(func(error) {}, nil)
		s.shardContext.EXPECT().GetCurrentExecution(ctx, gomock.Any()).
			Return(&persistence.GetCurrentExecutionResponse{RunID: s.currentRunID}, nil)
		expectReadLock(wfContext, &released)
		wfContext.EXPECT().LoadMutableStateToCache(ctx, s.shardContext).Return(mutableState, nil)
		mutableState.EXPECT().IsWorkflowExecutionRunning().Return(true)

		lease, err := s.checker.GetWorkflowReadLease(
			ctx, nil, nil, definition.NewWorkflowKey(s.namespaceID, s.workflowID, ""), chasm.WorkflowArchetypeID,
		)
		s.NoError(err)
		s.Same(mutableState, lease.GetMutableState())
		s.False(released)
	})
}

func (s *workflowConsistencyCheckerSuite) TestGetCurrentRunID_Success() {
	ctx := context.Background()

	released := false
	releaseFn := func(err error) { released = true }

	s.workflowCache.EXPECT().GetOrCreateCurrentExecution(
		ctx,
		s.shardContext,
		namespace.ID(s.namespaceID),
		s.workflowID,
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(releaseFn, nil)
	s.shardContext.EXPECT().GetCurrentExecution(
		ctx,
		&persistence.GetCurrentExecutionRequest{
			ShardID:     s.shardContext.GetShardID(),
			NamespaceID: s.namespaceID,
			WorkflowID:  s.workflowID,
			ArchetypeID: chasm.WorkflowArchetypeID,
		},
	).Return(&persistence.GetCurrentExecutionResponse{RunID: s.currentRunID}, nil)

	runID, err := s.checker.GetCurrentWorkflowRunID(ctx, s.namespaceID, s.workflowID, locks.PriorityHigh)
	s.NoError(err)
	s.Equal(s.currentRunID, runID)
	s.True(released)
}

func (s *workflowConsistencyCheckerSuite) TestGetCurrentRunID_Error() {
	ctx := context.Background()

	released := false
	releaseFn := func(err error) { released = true }

	s.workflowCache.EXPECT().GetOrCreateCurrentExecution(
		ctx,
		s.shardContext,
		namespace.ID(s.namespaceID),
		s.workflowID,
		chasm.WorkflowArchetypeID,
		locks.PriorityHigh,
	).Return(releaseFn, nil)
	s.shardContext.EXPECT().GetCurrentExecution(
		ctx,
		&persistence.GetCurrentExecutionRequest{
			ShardID:     s.shardContext.GetShardID(),
			NamespaceID: s.namespaceID,
			WorkflowID:  s.workflowID,
			ArchetypeID: chasm.WorkflowArchetypeID,
		},
	).Return(nil, serviceerror.NewUnavailable(""))

	runID, err := s.checker.GetCurrentWorkflowRunID(ctx, s.namespaceID, s.workflowID, locks.PriorityHigh)
	s.IsType(&serviceerror.Unavailable{}, err)
	s.Empty(runID)
	s.True(released)
}

func TestClockConsistencyCheck(t *testing.T) {
	t.Parallel()

	requestClock := vclock.NewVectorClock(1, 1, 10)
	ownershipLostErr := &persistence.ShardOwnershipLostError{
		ShardID: 1,
		Msg:     "ownership lost",
	}
	ownershipUnavailableErr := serviceerror.NewUnavailable("ownership check unavailable")
	testCases := []struct {
		name           string
		requestClock   *clockspb.VectorClock
		currentClock   *clockspb.VectorClock
		checkOwnership bool
		ownershipErr   error
		wantErr        error
	}{
		{
			name: "no request clock",
		},
		{
			name:         "no shard clock",
			requestClock: requestClock,
		},
		{
			name:         "different shard",
			requestClock: requestClock,
			currentClock: vclock.NewVectorClock(1, 2, 1),
		},
		{
			name:         "different cluster",
			requestClock: requestClock,
			currentClock: vclock.NewVectorClock(2, 1, 1),
		},
		{
			name:         "request clock behind",
			requestClock: requestClock,
			currentClock: vclock.NewVectorClock(1, 1, 20),
		},
		{
			name:         "request clock equal",
			requestClock: requestClock,
			currentClock: vclock.NewVectorClock(1, 1, 10),
		},
		{
			name:           "request clock ahead",
			checkOwnership: true,
			requestClock:   requestClock,
			currentClock:   vclock.NewVectorClock(1, 1, 1),
			wantErr:        serviceerror.NewInvalidArgument("invalid task token"),
		},
		{
			name:           "ownership lost",
			requestClock:   requestClock,
			currentClock:   vclock.NewVectorClock(1, 1, 1),
			checkOwnership: true,
			ownershipErr:   ownershipLostErr,
			wantErr:        ownershipLostErr,
		},
		{
			name:           "ownership check unavailable",
			requestClock:   requestClock,
			currentClock:   vclock.NewVectorClock(1, 1, 1),
			checkOwnership: true,
			ownershipErr:   ownershipUnavailableErr,
			wantErr:        ownershipUnavailableErr,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			controller := gomock.NewController(t)
			shardContext := historyi.NewMockShardContext(controller)
			checker := NewWorkflowConsistencyChecker(shardContext, nil)

			if tc.requestClock != nil {
				shardContext.EXPECT().CurrentVectorClock().Return(tc.currentClock)
			}
			if tc.checkOwnership {
				shardContext.EXPECT().AssertOwnership(ctx).Return(tc.ownershipErr)
			}

			err := checker.clockConsistencyCheck(ctx, tc.requestClock)
			require.Equal(t, tc.wantErr, err)
		})
	}
}
