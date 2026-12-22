package startworkflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	"go.temporal.io/server/chasm"
	chasmworkflow "go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/effect"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/protomock"
	"go.temporal.io/server/service/history/api"
	"go.temporal.io/server/service/history/configs"
	historyi "go.temporal.io/server/service/history/interfaces"
	"go.temporal.io/server/service/history/tests"
	"go.temporal.io/server/service/history/workflow"
	"go.temporal.io/server/service/history/workflow/update"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	testDeriveNamespaceID = "my-namespace-1234-5678-9abc-def012345678"
	testDeriveWorkflowID  = "my-workflow-id"
	testDeriveRequestID   = "my-request-id"
	testDeriveArchetypeID = 1
	testDeriveClusterID   = 1
)

func testCallbacks() []*commonpb.Callback {
	return []*commonpb.Callback{{
		Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: "http://localhost/callback"}},
	}}
}

func TestDeriveRunID_Deterministic(t *testing.T) {
	got := DeriveRunID(testDeriveNamespaceID, testDeriveWorkflowID, testDeriveArchetypeID, testDeriveRequestID, testDeriveClusterID)
	require.Equal(t, "291b333c-b896-5d8c-a196-d791dfe6ca28", got)
	second := DeriveRunID(testDeriveNamespaceID, testDeriveWorkflowID, testDeriveArchetypeID, testDeriveRequestID, testDeriveClusterID)
	require.Equal(t, got, second)

	parsed, err := uuid.Parse(got)
	require.NoError(t, err)
	require.Equal(t, uuid.Version(5), parsed.Version())
}

func TestDeriveRunID_EveryFieldMatters(t *testing.T) {
	base := DeriveRunID(testDeriveNamespaceID, testDeriveWorkflowID, testDeriveArchetypeID, testDeriveRequestID, testDeriveClusterID)

	for name, got := range map[string]string{
		"different namespaceID": DeriveRunID("11111111-2222-3333-4444-555555555555", testDeriveWorkflowID, testDeriveArchetypeID, testDeriveRequestID, testDeriveClusterID),
		"different workflowID":  DeriveRunID(testDeriveNamespaceID, "other-workflow-id", testDeriveArchetypeID, testDeriveRequestID, testDeriveClusterID),
		"different archetypeID": DeriveRunID(testDeriveNamespaceID, testDeriveWorkflowID, testDeriveArchetypeID+1, testDeriveRequestID, testDeriveClusterID),
		"different requestID":   DeriveRunID(testDeriveNamespaceID, testDeriveWorkflowID, testDeriveArchetypeID, "other-request-id", testDeriveClusterID),
		"empty requestID":       DeriveRunID(testDeriveNamespaceID, testDeriveWorkflowID, testDeriveArchetypeID, "", testDeriveClusterID),
		"different clusterID":   DeriveRunID(testDeriveNamespaceID, testDeriveWorkflowID, testDeriveArchetypeID, testDeriveRequestID, testDeriveClusterID+1),
	} {
		require.NotEqual(t, base, got, "%s must derive a different run ID", name)
	}
}

// TestDeriveRunID_FieldsAreUnambiguouslyFramed guards the length-prefixing.
func TestDeriveRunID_FieldsAreUnambiguouslyFramed(t *testing.T) {
	left := DeriveRunID(testDeriveNamespaceID, "a", testDeriveArchetypeID, "bc", testDeriveClusterID)
	right := DeriveRunID(testDeriveNamespaceID, "ab", testDeriveArchetypeID, "c", testDeriveClusterID)
	require.NotEqual(t, left, right)
}

// Callbacks attached on conflict must reserve those of the workflow's in-flight Updates, or they
// could consume the headroom those Updates were admitted against, and the execution would exceed
// its limits once they are accepted.
func TestValidateAttachedCallbacks_ReservesInFlightUpdateCallbacks(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	ms := historyi.NewMockMutableState(ctrl)
	ms.EXPECT().GetCurrentVersion().Return(int64(1)).AnyTimes()
	ms.EXPECT().VisitUpdates(gomock.Any()).AnyTimes()
	ms.EXPECT().IsWorkflowExecutionRunning().Return(true).AnyTimes()
	ms.EXPECT().GetCompletedUpdate(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound("not found")).AnyTimes()

	updateReg := update.NewRegistry(ms)
	inFlightReq := &updatepb.Request{
		Meta:                &updatepb.Meta{UpdateId: "in-flight-update-id"},
		Input:               &updatepb.Input{Name: "not_empty"},
		RequestId:           "in-flight-request-id",
		CompletionCallbacks: testCallbacks(),
	}
	inFlightUpd, _, err := updateReg.FindOrCreate(ctx, "in-flight-update-id")
	require.NoError(t, err)
	require.NoError(t, inFlightUpd.Admit(inFlightReq, workflow.WithEffects(effect.Immediate(ctx), ms)))

	wfContext := historyi.NewMockWorkflowContext(ctrl)
	wfContext.EXPECT().UpdateRegistry(gomock.Any()).Return(updateReg)

	attached := testCallbacks()
	limitErr := serviceerror.NewFailedPrecondition("cannot attach more than 1 callbacks to an execution")
	// The in-flight request round-trips through the Registry's serialized copy.
	ms.EXPECT().ValidateCallbackAddition(
		protomock.Eq([]chasmworkflow.CallbackAddition{{
			UpdateID:  "in-flight-update-id",
			RequestID: "in-flight-request-id",
			Callbacks: inFlightReq.CompletionCallbacks,
		}}),
		chasmworkflow.CallbackAddition{RequestID: "attach-request-id", Callbacks: attached},
	).Return(limitErr)

	err = validateAttachedCallbacks(ctx, api.NewWorkflowLease(wfContext, nil, ms), "attach-request-id", attached)
	require.ErrorIs(t, err, limitErr)
}

func TestValidateAttachedCallbacks_NothingAttached(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	// Neither the Registry nor the mutable state is consulted.
	wfContext := historyi.NewMockWorkflowContext(ctrl)
	ms := historyi.NewMockMutableState(ctrl)

	require.NoError(t, validateAttachedCallbacks(context.Background(), api.NewWorkflowLease(wfContext, nil, ms), "", nil))
}

func TestPrepareEagerDispatchCheck(t *testing.T) {
	t.Parallel()

	priority := &commonpb.Priority{PriorityKey: 2}
	testCases := []struct {
		name             string
		checkEnabled     bool
		firstTaskBackoff bool
		response         *matchingservice.GrantEagerDispatchResponse
		matchingErr      error
		wantDeniedReason metrics.ReasonString
	}{
		{
			name: "check disabled",
		},
		{
			name:         "granted",
			checkEnabled: true,
			response: &matchingservice.GrantEagerDispatchResponse{Items: []*matchingservice.GrantEagerDispatchResponse_Item{
				{GrantedCount: 1},
			}},
		},
		{
			name:         "denied",
			checkEnabled: true,
			response: &matchingservice.GrantEagerDispatchResponse{Items: []*matchingservice.GrantEagerDispatchResponse_Item{
				{},
			}},
			wantDeniedReason: eagerStartDeniedReasonDispatchNotGranted,
		},
		{
			name:             "matching error",
			checkEnabled:     true,
			matchingErr:      errors.New("matching unavailable"),
			wantDeniedReason: eagerStartDeniedReasonDispatchNotGranted,
		},
		{
			// Matching isn't asked when eager start is already denied, so no grant is spent.
			name:             "eager already denied",
			checkEnabled:     true,
			firstTaskBackoff: true,
			wantDeniedReason: eagerStartDeniedReasonFirstWorkflowTaskBackoff,
		},
	}

	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			configClient := dynamicconfig.NewMemoryClient()
			configClient.OverrideSetting(dynamicconfig.EnableWorkflowEagerDispatchCheck, test.checkEnabled)
			config := configs.NewConfig(dynamicconfig.NewCollection(configClient, log.NewNoopLogger()), 1)
			metricsHandler := metricstest.NewCaptureHandler()
			capture := metricsHandler.StartCapture()
			shardContext := historyi.NewMockShardContext(ctrl)
			shardContext.EXPECT().GetConfig().Return(config).AnyTimes()
			shardContext.EXPECT().GetMetricsHandler().Return(metricsHandler).AnyTimes()
			shardContext.EXPECT().GetLogger().Return(log.NewNoopLogger()).AnyTimes()
			shardContext.EXPECT().GetThrottledLogger().Return(log.NewNoopLogger()).AnyTimes()

			grantRequested := test.checkEnabled && !test.firstTaskBackoff
			matchingClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
			if grantRequested {
				matchingClient.EXPECT().GrantEagerDispatch(gomock.Any(), protomock.Eq(&matchingservice.GrantEagerDispatchRequest{
					NamespaceId: tests.NamespaceID.String(),
					TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
						TaskQueue:     "workflow-task-queue",
						TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
					},
					Items: []*matchingservice.GrantEagerDispatchRequest_Item{{Count: 1, Priority: priority}},
				})).Return(test.response, test.matchingErr)
			}

			var firstTaskBackoff *durationpb.Duration
			if test.firstTaskBackoff {
				firstTaskBackoff = durationpb.New(time.Minute)
			}
			starter := &Starter{
				shardContext:   shardContext,
				matchingClient: matchingClient,
				namespace:      tests.LocalNamespaceEntry,
				request: &historyservice.StartWorkflowExecutionRequest{
					NamespaceId:              tests.NamespaceID.String(),
					FirstWorkflowTaskBackoff: firstTaskBackoff,
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						Namespace:             tests.Namespace.String(),
						RequestId:             "request-id",
						WorkflowId:            "workflow-id",
						WorkflowType:          &commonpb.WorkflowType{Name: "workflow-type"},
						TaskQueue:             &taskqueuepb.TaskQueue{Name: "workflow-task-queue"},
						RequestEagerExecution: true,
						Priority:              priority,
					},
				},
			}
			require.NoError(t, starter.prepare(t.Context()))
			require.Equal(t, test.wantDeniedReason == "", starter.requestEagerStart())

			sent := capture.Snapshot()[metrics.EagerDispatchRequestsSent.Name()]
			if grantRequested {
				require.Len(t, sent, 1)
				require.Equal(t, enumspb.TASK_QUEUE_TYPE_WORKFLOW.String(), sent[0].Tags[metrics.TaskTypeTagName])
				require.Equal(t, metrics.HistoryStartWorkflowExecutionScope, sent[0].Tags[metrics.OperationTagName])
				// The activity paths that emit this metric have no workflow type tag.
				require.NotContains(t, sent[0].Tags, metrics.WorkflowTypeTag("").Key)
			} else {
				require.Empty(t, sent)
			}

			reasonTag := metrics.ReasonTag(test.wantDeniedReason)
			var deniedReasons []string
			for _, recording := range capture.Snapshot()[metrics.WorkflowEagerExecutionDeniedCounter.Name()] {
				deniedReasons = append(deniedReasons, recording.Tags[reasonTag.Key])
			}
			if test.wantDeniedReason == "" {
				require.Empty(t, deniedReasons)
			} else {
				require.Equal(t, []string{reasonTag.Value}, deniedReasons)
			}
		})
	}
}

func TestGrantEagerWorkflowDispatchVersion(t *testing.T) {
	t.Parallel()

	version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: "deployment", BuildId: "build-id"}
	testCases := []struct {
		name        string
		override    *workflowpb.VersioningOverride
		wantVersion *deploymentspb.WorkerDeploymentVersion
	}{
		{
			name: "no override",
		},
		{
			name: "pinned override",
			override: &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_Pinned{
				Pinned: &workflowpb.VersioningOverride_PinnedOverride{
					Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
					Version:  version,
				},
			}},
			wantVersion: &deploymentspb.WorkerDeploymentVersion{DeploymentName: "deployment", BuildId: "build-id"},
		},
		{
			name: "one-time override",
			override: &workflowpb.VersioningOverride{Override: &workflowpb.VersioningOverride_OneTime{
				OneTime: &workflowpb.VersioningOverride_OneTimeOverride{TargetDeploymentVersion: version},
			}},
			wantVersion: &deploymentspb.WorkerDeploymentVersion{DeploymentName: "deployment", BuildId: "build-id"},
		},
	}

	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			shardContext := historyi.NewMockShardContext(ctrl)
			shardContext.EXPECT().GetConfig().Return(tests.NewDynamicConfig()).AnyTimes()
			shardContext.EXPECT().GetMetricsHandler().Return(metrics.NoopMetricsHandler).AnyTimes()
			matchingClient := matchingservicemock.NewMockMatchingServiceClient(ctrl)
			matchingClient.EXPECT().GrantEagerDispatch(gomock.Any(), protomock.Eq(&matchingservice.GrantEagerDispatchRequest{
				NamespaceId: tests.NamespaceID.String(),
				TaskQueuePartition: &taskqueuespb.TaskQueuePartition{
					TaskQueue:     "workflow-task-queue",
					TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				},
				Items: []*matchingservice.GrantEagerDispatchRequest_Item{{Count: 1, Version: test.wantVersion}},
			})).Return(&matchingservice.GrantEagerDispatchResponse{Items: []*matchingservice.GrantEagerDispatchResponse_Item{
				{GrantedCount: 1},
			}}, nil)

			starter := &Starter{
				shardContext:   shardContext,
				matchingClient: matchingClient,
				namespace:      tests.LocalNamespaceEntry,
				request: &historyservice.StartWorkflowExecutionRequest{
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						TaskQueue:          &taskqueuepb.TaskQueue{Name: "workflow-task-queue"},
						VersioningOverride: test.override,
					},
				},
			}
			require.True(t, starter.grantEagerWorkflowDispatch(context.Background()))
		})
	}
}

func TestResolvePreCondition(t *testing.T) {
	t.Parallel()

	const (
		workflowID = "workflow-id"
		runID      = "run-id"
		firstRunID = "first-run-id"
	)
	workflowKey := definition.NewWorkflowKey(tests.NamespaceID.String(), workflowID, runID)
	testCases := []struct {
		name               string
		state              enumsspb.WorkflowExecutionState
		status             enumspb.WorkflowExecutionStatus
		attachedRequestID  bool
		conflictPolicy     enumspb.WorkflowIdConflictPolicy
		reusePolicy        enumspb.WorkflowIdReusePolicy
		onConflictOptions  *workflowpb.OnConflictOptions
		wantFallThrough    bool
		wantAlreadyStarted bool
		wantReused         bool
	}{
		{name: "request ID already attached", attachedRequestID: true, conflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL, wantFallThrough: true},
		{name: "running with conflict policy fail", conflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL, wantAlreadyStarted: true},
		{name: "running with conflict policy use existing", conflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING, wantReused: true},
		{
			name:              "running with conflict policy use existing and on conflict options",
			conflictPolicy:    enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
			onConflictOptions: &workflowpb.OnConflictOptions{AttachRequestId: true},
			wantFallThrough:   true,
		},
		{name: "running with conflict policy terminate existing", conflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING, wantFallThrough: true},
		{
			name:               "completed with reuse policy reject duplicate",
			state:              enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			status:             enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
			reusePolicy:        enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			wantAlreadyStarted: true,
		},
		{
			name:               "completed successfully with reuse policy allow duplicate failed only",
			state:              enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			status:             enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			reusePolicy:        enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
			wantAlreadyStarted: true,
		},
		{
			name:            "failed with reuse policy allow duplicate failed only",
			state:           enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			status:          enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
			reusePolicy:     enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
			wantFallThrough: true,
		},
		{
			name:            "completed with reuse policy allow duplicate",
			state:           enumsspb.WORKFLOW_EXECUTION_STATE_COMPLETED,
			status:          enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			reusePolicy:     enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			wantFallThrough: true,
		},
	}

	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctrl := gomock.NewController(t)
			shardContext := historyi.NewMockShardContext(ctrl)
			shardContext.EXPECT().GetConfig().Return(tests.NewDynamicConfig()).AnyTimes()
			shardContext.EXPECT().GetTimeSource().Return(clock.NewRealTimeSource()).AnyTimes()

			state, status := test.state, test.status
			if state == enumsspb.WORKFLOW_EXECUTION_STATE_UNSPECIFIED {
				state, status = enumsspb.WORKFLOW_EXECUTION_STATE_RUNNING, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
			}
			requestIDs := map[string]*persistencespb.RequestIDInfo{
				"start-request-id": {EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED},
			}
			if test.attachedRequestID {
				requestIDs["request-id"] = &persistencespb.RequestIDInfo{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED}
			}
			mutableState := historyi.NewMockMutableState(ctrl)
			mutableState.EXPECT().GetExecutionState().Return(&persistencespb.WorkflowExecutionState{
				RunId:      runID,
				State:      state,
				Status:     status,
				RequestIds: requestIDs,
			}).AnyTimes()
			mutableState.EXPECT().GetFirstRunID(gomock.Any()).Return(firstRunID, nil).AnyTimes()

			starter := &Starter{
				shardContext: shardContext,
				namespace:    tests.LocalNamespaceEntry,
				request: &historyservice.StartWorkflowExecutionRequest{
					NamespaceId: tests.NamespaceID.String(),
					StartRequest: &workflowservice.StartWorkflowExecutionRequest{
						Namespace:                tests.Namespace.String(),
						RequestId:                "request-id",
						WorkflowId:               workflowID,
						WorkflowIdConflictPolicy: test.conflictPolicy,
						WorkflowIdReusePolicy:    test.reusePolicy,
						OnConflictOptions:        test.onConflictOptions,
					},
				},
			}

			result := starter.resolvePreCondition(t.Context(), workflowKey, mutableState)
			switch {
			case test.wantFallThrough:
				require.Nil(t, result)
			case test.wantAlreadyStarted:
				require.NotNil(t, result)
				require.Equal(t, StartErr, result.outcome)
				var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
				require.ErrorAs(t, result.err, &alreadyStarted)
				require.Equal(t, runID, alreadyStarted.RunId)
				require.Equal(t, "start-request-id", alreadyStarted.StartRequestId)
			case test.wantReused:
				require.NotNil(t, result)
				require.NoError(t, result.err)
				require.Equal(t, StartReused, result.outcome)
				require.Equal(t, runID, result.resp.GetRunId())
				require.Equal(t, firstRunID, result.resp.GetFirstExecutionRunId())
				require.False(t, result.resp.GetStarted())
				require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, result.resp.GetStatus())
			default:
				require.FailNow(t, "test case has no expectation")
			}
		})
	}
}

func TestPreConditionCheck(t *testing.T) {
	t.Parallel()

	newStarter := func(ctrl *gomock.Controller, derivedRunID bool) (*Starter, *historyi.MockShardContext, *api.MockWorkflowConsistencyChecker) {
		shardContext := historyi.NewMockShardContext(ctrl)
		shardContext.EXPECT().GetShardID().Return(int32(1)).AnyTimes()
		checker := api.NewMockWorkflowConsistencyChecker(ctrl)
		return &Starter{
			shardContext:               shardContext,
			workflowConsistencyChecker: checker,
			namespace:                  tests.LocalNamespaceEntry,
			derivedRunID:               derivedRunID,
			request: &historyservice.StartWorkflowExecutionRequest{
				NamespaceId: tests.NamespaceID.String(),
				StartRequest: &workflowservice.StartWorkflowExecutionRequest{
					RequestId:  "request-id",
					WorkflowId: "workflow-id",
				},
			},
		}, shardContext, checker
	}

	t.Run("derived run ID skips the check", func(t *testing.T) {
		starter, _, _ := newStarter(gomock.NewController(t), true)
		result, err := starter.preConditionCheck(t.Context())
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("no current run", func(t *testing.T) {
		starter, shardContext, _ := newStarter(gomock.NewController(t), false)
		shardContext.EXPECT().GetCurrentExecution(gomock.Any(), gomock.Any()).Return(nil, serviceerror.NewNotFound(""))
		result, err := starter.preConditionCheck(t.Context())
		require.NoError(t, err)
		require.Nil(t, result)
	})

	t.Run("checks the current run", func(t *testing.T) {
		starter, shardContext, checker := newStarter(gomock.NewController(t), false)
		shardContext.EXPECT().GetCurrentExecution(gomock.Any(), &persistence.GetCurrentExecutionRequest{
			ShardID:     1,
			NamespaceID: tests.NamespaceID.String(),
			WorkflowID:  "workflow-id",
			ArchetypeID: chasm.WorkflowArchetypeID,
		}).Return(&persistence.GetCurrentExecutionResponse{RunID: "run-id"}, nil)
		rejectErr := serviceerror.NewWorkflowExecutionAlreadyStarted("started", "", "run-id")
		checker.EXPECT().WorkflowPreConditionCheck(
			gomock.Any(),
			nil,
			definition.NewWorkflowKey(tests.NamespaceID.String(), "workflow-id", "run-id"),
			chasm.WorkflowArchetypeID,
			gomock.Any(),
		).Return(&startPreConditionResult{outcome: StartErr, err: rejectErr}, nil)

		result, err := starter.preConditionCheck(t.Context())
		require.ErrorIs(t, err, rejectErr)
		require.Equal(t, StartErr, result.GetOutcome())
	})
}
