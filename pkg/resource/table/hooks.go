// Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"). You may
// not use this file except in compliance with the License. A copy of the
// License is located at
//
//     http://aws.amazon.com/apache2.0/
//
// or in the "license" file accompanying this file. This file is distributed
// on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
// express or implied. See the License for the specific language governing
// permissions and limitations under the License.

package table

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	ackcompare "github.com/aws-controllers-k8s/runtime/pkg/compare"
	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	ackrequeue "github.com/aws-controllers-k8s/runtime/pkg/requeue"
	ackrtlog "github.com/aws-controllers-k8s/runtime/pkg/runtime/log"
	ackutil "github.com/aws-controllers-k8s/runtime/pkg/util"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	corev1 "k8s.io/api/core/v1"

	"github.com/aws-controllers-k8s/dynamodb-controller/apis/v1alpha1"
	svcapitypes "github.com/aws-controllers-k8s/dynamodb-controller/apis/v1alpha1"
)

var (
	ErrTableDeleting = fmt.Errorf(
		"table in '%v' state, cannot be modified or deleted",
		svcsdktypes.TableStatusDeleting,
	)
	ErrTableCreating = fmt.Errorf(
		"table in '%v' state, cannot be modified or deleted",
		svcsdktypes.TableStatusCreating,
	)
	ErrTableUpdating = fmt.Errorf(
		"table in '%v' state, cannot be modified or deleted",
		svcsdktypes.TableStatusUpdating,
	)
	ErrTableGSIsUpdating = fmt.Errorf(
		"table GSIs in '%v' state, cannot be modified or deleted",
		svcsdktypes.IndexStatusCreating,
	)
	ErrTableReplicasUpdating = fmt.Errorf(
		"table replica in '%v' state, cannot be modified or deleted",
		svcsdktypes.ReplicaStatusUpdating,
	)
)

// TerminalStatuses are the status strings that are terminal states for a
// DynamoDB table
var TerminalStatuses = []v1alpha1.TableStatus_SDK{
	v1alpha1.TableStatus_SDK_ARCHIVING,
	v1alpha1.TableStatus_SDK_DELETING,
}

var (
	DefaultTTLEnabledValue  = false
	DefaultPITREnabledValue = false
)

var (
	requeueWaitWhileDeleting = ackrequeue.NeededAfter(
		ErrTableDeleting,
		5*time.Second,
	)
	requeueWaitWhileCreating = ackrequeue.NeededAfter(
		ErrTableCreating,
		5*time.Second,
	)
	requeueWaitWhileUpdating = ackrequeue.NeededAfter(
		ErrTableUpdating,
		10*time.Second,
	)
	requeueWaitGSIReady = ackrequeue.NeededAfter(
		ErrTableGSIsUpdating,
		10*time.Second,
	)
	requeueWaitReplicasActive = ackrequeue.NeededAfter(
		ErrTableReplicasUpdating,
		10*time.Second,
	)
)

// tableHasTerminalStatus returns whether the supplied Dynamodb table is in a
// terminal state
func tableHasTerminalStatus(r *resource) bool {
	if r.ko.Status.TableStatus == nil {
		return false
	}
	ts := *r.ko.Status.TableStatus
	for _, s := range TerminalStatuses {
		if ts == string(s) {
			return true
		}
	}
	return false
}

// isTableCreating returns true if the supplied DynamodbDB table is in the process
// of being created
func isTableCreating(r *resource) bool {
	if r.ko.Status.TableStatus == nil {
		return false
	}
	dbis := *r.ko.Status.TableStatus
	return dbis == string(v1alpha1.TableStatus_SDK_CREATING)
}

// isTableDeleting returns true if the supplied DynamodbDB table is in the process
// of being deleted
func isTableDeleting(r *resource) bool {
	if r.ko.Status.TableStatus == nil {
		return false
	}
	dbis := *r.ko.Status.TableStatus
	return dbis == string(v1alpha1.TableStatus_SDK_DELETING)
}

// isTableUpdating returns true if the supplied DynamodbDB table is in the process
// of being deleted
func isTableUpdating(r *resource) bool {
	if r.ko.Status.TableStatus == nil {
		return false
	}
	dbis := *r.ko.Status.TableStatus
	return dbis == string(v1alpha1.TableStatus_SDK_UPDATING)
}

func isTableContributorInsightsUpdating(r *resource) bool {
	if r.ko.Spec.ContributorInsights == nil {
		return false
	}
	insightStatus := *r.ko.Spec.ContributorInsights
	return insightStatus == string(svcsdktypes.ContributorInsightsStatusEnabling) ||
		insightStatus == string(svcsdktypes.ContributorInsightsStatusDisabling)
}

func (rm *resourceManager) customUpdateTable(
	ctx context.Context,
	desired *resource,
	latest *resource,
	delta *ackcompare.Delta,
) (updated *resource, err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.customUpdateTable")
	defer func(err error) { exit(err) }(err)

	if isTableDeleting(latest) {
		msg := "table is currently being deleted"
		setSyncedCondition(desired, corev1.ConditionFalse, &msg, nil)
		return desired, requeueWaitWhileDeleting
	}
	if isTableCreating(latest) {
		msg := "table is currently being created"
		setSyncedCondition(desired, corev1.ConditionFalse, &msg, nil)
		return desired, requeueWaitWhileCreating
	}

	// Merge in the information we read from the API call above to the copy of
	// the original Kubernetes object we passed to the function
	ko := desired.ko.DeepCopy()
	rm.setStatusDefaults(ko)

	if delta.DifferentAt("Spec.Tags") {
		if err := rm.syncTableTags(ctx, desired, latest); err != nil {
			return nil, err
		}
	}

	// ResourcePolicy can be updated independently of table state
	if delta.DifferentAt("Spec.ResourcePolicy") {
		if latest.ko.Status.ACKResourceMetadata == nil || latest.ko.Status.ACKResourceMetadata.ARN == nil {
			rlog.Debug("skipping ResourcePolicy sync - table ARN not available yet")
			return &resource{ko}, requeueWaitWhileCreating
		}

		err = rm.syncResourcePolicy(ctx, desired, latest)
		if err != nil {
			return nil, fmt.Errorf("cannot update table resource policy %w", err)
		}
	}

	if !delta.DifferentExcept("Spec.Tags", "Spec.ResourcePolicy") {
		return &resource{ko}, nil
	}

	if isTableUpdating(latest) {
		msg := "table is currently being updated"
		setSyncedCondition(desired, corev1.ConditionFalse, &msg, nil)
		return desired, requeueWaitWhileUpdating
	}
	if tableHasTerminalStatus(latest) {
		msg := "table is in '" + *latest.ko.Status.TableStatus + "' status"
		setTerminalCondition(desired, corev1.ConditionTrue, &msg, nil)
		setSyncedCondition(desired, corev1.ConditionTrue, nil, nil)
		return desired, nil
	}

	if delta.DifferentAt("Spec.TimeToLive") {
		if err := rm.syncTTL(ctx, desired, latest); err != nil {
			// Ignore "already disabled errors"
			if awsErr, ok := ackerr.AWSError(err); ok && !(awsErr.ErrorCode() == "ValidationException" &&
				strings.HasPrefix(awsErr.ErrorMessage(), "TimeToLive is already disabled")) {
				return nil, err
			}
		}
	}

	if delta.DifferentAt("Spec.SSESpecification") {
		if err := rm.syncTableSSESpecification(ctx, desired); err != nil {
			return nil, fmt.Errorf("cannot update table %w", err)
		}
	}

	addedGSIs, updatedGSIs, removedGSIs := computeGlobalSecondaryIndexDelta(
		latest.ko.Spec.GlobalSecondaryIndexes,
		desired.ko.Spec.GlobalSecondaryIndexes,
		isGSIProvisionedThroughputManagedByExternalAutoscaler(desired.ko),
	)

	// Delete GSIs that have been removed first to avoid errors when updating table properties
	// where required values have not been set for removed GSIs.
	if delta.DifferentAt("Spec.GlobalSecondaryIndexes") && len(removedGSIs) > 0 {
		err = rm.deleteGSIs(ctx, desired, latest, removedGSIs)
		if err != nil {
			return nil, err
		}
	}

	// If billing mode changing from PAY_PER_REQUEST to PROVISIONED, need to include all GSI updates. Otherwise,
	// need to perform GSI updates one at a time afterwards.
	if delta.DifferentAt("Spec.BillingMode") ||
		delta.DifferentAt("Spec.TableClass") || delta.DifferentAt("Spec.DeletionProtectionEnabled") {
		if err := rm.syncTable(ctx, desired, latest, delta); err != nil {
			return nil, err
		}
		// A billing mode change leaves the table UPDATING, and the remaining
		// updates were computed against the previous billing mode (e.g. a
		// PROVISIONED -> PAY_PER_REQUEST switch would otherwise fall through to
		// syncTableProvisionedThroughput with empty capacity, which AWS rejects
		// with a terminal ValidationException). Requeue and finish them once
		// the table settles.
		if delta.DifferentAt("Spec.BillingMode") {
			return nil, requeueWaitWhileUpdating
		}
	}

	if delta.DifferentAt("Spec.ContinuousBackups") {
		err = rm.syncContinuousBackup(ctx, desired)
		if err != nil {
			return nil, fmt.Errorf("cannot update table %w", err)
		}
	}

	if delta.DifferentAt("Spec.ContributorInsights") {
		err = rm.updateContributorInsights(ctx, desired)
		if err != nil {
			return &resource{ko}, err
		}
	}

	// Update any GSIs that have been modified.
	if delta.DifferentAt("Spec.GlobalSecondaryIndexes") && len(updatedGSIs) > 0 {
		if err := rm.updateGSIs(ctx, desired, latest, updatedGSIs); err != nil {
			return nil, err
		}
	}

	// We want to update fast fields first
	// Then attributes
	// then GSI
	if delta.DifferentExcept("Spec.Tags", "Spec.TimeToLive") {
		switch {
		case delta.DifferentAt("Spec.StreamSpecification"):
			if err := rm.syncTable(ctx, desired, latest, delta); err != nil {
				return nil, err
			}
		case delta.DifferentAt("Spec.ProvisionedThroughput"):
			if err := rm.syncTableProvisionedThroughput(ctx, desired); err != nil {
				return nil, err
			}
		case delta.DifferentAt("Spec.OnDemandThroughput"):
			if err := rm.syncTableOnDemandThroughput(ctx, desired); err != nil {
				return nil, err
			}
		case delta.DifferentAt("Spec.WarmThroughput"):
			if err := rm.syncTableWarmThroughput(ctx, desired, latest); err != nil {
				return nil, err
			}
		case delta.DifferentAt("Spec.GlobalSecondaryIndexes.WarmThroughput"):
			if err := rm.syncGSIWarmThroughput(ctx, desired, latest); err != nil {
				return nil, err
			}
		// Create any new GSIs once all existing GSI have been updated.
		case delta.DifferentAt("Spec.GlobalSecondaryIndexes") && len(addedGSIs) > 0:
			if err := rm.addGSIs(ctx, desired, latest, addedGSIs); err != nil {
				return nil, err
			}
		case delta.DifferentAt("Spec.TableReplicas"):
			// Enabling replicas required streams enabled and StreamViewType to be NEW_AND_OLD_IMAGES
			// Version 2019.11.21  TableUpdate API requirement
			if !hasStreamSpecificationWithNewAndOldImages(desired) {
				msg := "table must have DynamoDB Streams enabled with StreamViewType set to NEW_AND_OLD_IMAGES for replica updates"
				rlog.Debug(msg)
				return nil, ackerr.NewTerminalError(errors.New(msg))
			}
			if err := rm.syncReplicas(ctx, latest, desired); err != nil {
				return nil, err
			}
		}
	}

	return &resource{ko}, requeueWaitWhileUpdating
}

// syncTable updates a given table billing mode, stream specification
// or SSE specification.
func (rm *resourceManager) syncTable(
	ctx context.Context,
	desired *resource,
	latest *resource,
	delta *ackcompare.Delta,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.syncTable")
	defer exit(err)

	input, err := rm.newUpdateTablePayload(ctx, desired, latest, delta)
	if err != nil {
		return err
	}
	_, err = rm.sdkapi.UpdateTable(ctx, input)
	rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
	if err != nil {
		return fmt.Errorf("cannot update table %w", err)
	}
	// If GSI update were included in the table update we need to requeue.
	if len(input.GlobalSecondaryIndexUpdates) > 0 {
		return requeueWaitGSIReady
	}

	return nil
}

// newUpdateTablePayload constructs the updateTableInput object.
func (rm *resourceManager) newUpdateTablePayload(
	ctx context.Context,
	desired *resource,
	latest *resource,
	delta *ackcompare.Delta,
) (*svcsdk.UpdateTableInput, error) {
	input := &svcsdk.UpdateTableInput{
		TableName: aws.String(*desired.ko.Spec.TableName),
	}
	latestBillingMode := svcsdktypes.BillingMode(*latest.ko.Spec.BillingMode)
	if delta.DifferentAt("Spec.BillingMode") {
		if desired.ko.Spec.BillingMode != nil {
			input.BillingMode = svcsdktypes.BillingMode(*desired.ko.Spec.BillingMode)
		} else {
			// set biling mode to the default value `PROVISIONED`
			input.BillingMode = svcsdktypes.BillingModeProvisioned
		}

		if input.BillingMode == svcsdktypes.BillingModeProvisioned {
			input.ProvisionedThroughput = &svcsdktypes.ProvisionedThroughput{}
			if desired.ko.Spec.ProvisionedThroughput != nil {
				if desired.ko.Spec.ProvisionedThroughput.ReadCapacityUnits != nil {
					input.ProvisionedThroughput.ReadCapacityUnits = aws.Int64(
						*desired.ko.Spec.ProvisionedThroughput.ReadCapacityUnits,
					)
				} else {
					input.ProvisionedThroughput.ReadCapacityUnits = aws.Int64(0)
				}

				if desired.ko.Spec.ProvisionedThroughput.WriteCapacityUnits != nil {
					input.ProvisionedThroughput.WriteCapacityUnits = aws.Int64(
						*desired.ko.Spec.ProvisionedThroughput.WriteCapacityUnits,
					)
				} else {
					input.ProvisionedThroughput.WriteCapacityUnits = aws.Int64(0)
				}
			}
		}

		// If billing mode is changing from PAY_PER_REQUEST to PROVISIONED we need to include all GSI updates
		if latestBillingMode == svcsdktypes.BillingModePayPerRequest && input.BillingMode == svcsdktypes.BillingModeProvisioned {
			// Switching to PROVISIONED requires an initial capacity for every
			// index, so throughput is always compared here.
			_, updatedGSIs, _ := computeGlobalSecondaryIndexDelta(
				latest.ko.Spec.GlobalSecondaryIndexes,
				desired.ko.Spec.GlobalSecondaryIndexes,
				false,
			)

			// DynamoDB API fails if GSI updates are empty. Only set GlobalSecondaryIndexUpdates
			// if there are GSIs to update.
			if len(updatedGSIs) > 0 {
				input.GlobalSecondaryIndexUpdates = []svcsdktypes.GlobalSecondaryIndexUpdate{}
				for _, updatedGSI := range updatedGSIs {
					update := svcsdktypes.GlobalSecondaryIndexUpdate{
						Update: &svcsdktypes.UpdateGlobalSecondaryIndexAction{
							IndexName:             aws.String(*updatedGSI.IndexName),
							ProvisionedThroughput: newSDKProvisionedThroughput(updatedGSI.ProvisionedThroughput),
						},
					}
					input.GlobalSecondaryIndexUpdates = append(input.GlobalSecondaryIndexUpdates, update)
				}
			}
		}
	}
	if delta.DifferentAt("Spec.StreamSpecification") {
		if desired.ko.Spec.StreamSpecification != nil {
			if desired.ko.Spec.StreamSpecification.StreamEnabled != nil {
				input.StreamSpecification = &svcsdktypes.StreamSpecification{
					StreamEnabled: aws.Bool(*desired.ko.Spec.StreamSpecification.StreamEnabled),
				}
				// Only set streamViewType when streamSpefication is enabled and streamViewType is non-nil.
				if *desired.ko.Spec.StreamSpecification.StreamEnabled &&
					desired.ko.Spec.StreamSpecification.StreamViewType != nil {
					input.StreamSpecification.StreamViewType = svcsdktypes.StreamViewType(
						*desired.ko.Spec.StreamSpecification.StreamViewType,
					)
				}
			} else {
				input.StreamSpecification = &svcsdktypes.StreamSpecification{
					StreamEnabled: aws.Bool(false),
				}
			}
		}
	}
	if delta.DifferentAt("Spec.TableClass") {
		if desired.ko.Spec.TableClass != nil {
			input.TableClass = svcsdktypes.TableClass(*desired.ko.Spec.TableClass)
		}
	}

	if delta.DifferentAt("Spec.DeletionProtectionEnabled") {
		input.DeletionProtectionEnabled = aws.Bool(*desired.ko.Spec.DeletionProtectionEnabled)
	}

	return input, nil
}

// syncTableSSESpecification updates a given table SSE Specification
func (rm *resourceManager) syncTableSSESpecification(
	ctx context.Context,
	r *resource,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.syncTableSSESpecification")
	defer exit(err)

	input := &svcsdk.UpdateTableInput{
		TableName: aws.String(*r.ko.Spec.TableName),
	}
	if r.ko.Spec.SSESpecification != nil {
		input.SSESpecification = &svcsdktypes.SSESpecification{}
		if r.ko.Spec.SSESpecification.Enabled != nil {
			input.SSESpecification.Enabled = aws.Bool(*r.ko.Spec.SSESpecification.Enabled)
			if *input.SSESpecification.Enabled {
				if r.ko.Spec.SSESpecification.SSEType != nil {
					input.SSESpecification.SSEType = svcsdktypes.SSEType(*r.ko.Spec.SSESpecification.SSEType)
				}
				if r.ko.Spec.SSESpecification.KMSMasterKeyID != nil {
					input.SSESpecification.KMSMasterKeyId = aws.String(
						*r.ko.Spec.SSESpecification.KMSMasterKeyID,
					)
				}
			}
		} else {
			input.SSESpecification = &svcsdktypes.SSESpecification{
				Enabled: aws.Bool(false),
			}
		}
	}

	_, err = rm.sdkapi.UpdateTable(ctx, input)
	rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
	if err != nil {
		return err
	}
	return err
}

// syncTableOnDemandThroughput updates a given table on-demand throughput settings
func (rm *resourceManager) syncTableOnDemandThroughput(
	ctx context.Context,
	r *resource,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.syncTableOnDemandThroughput")
	defer exit(err)

	input := &svcsdk.UpdateTableInput{
		TableName:          aws.String(*r.ko.Spec.TableName),
		OnDemandThroughput: newSDKOnDemandThroughput(r.ko.Spec.OnDemandThroughput),
	}

	_, err = rm.sdkapi.UpdateTable(ctx, input)
	rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
	if err != nil {
		return err
	}
	return nil
}

// syncTableWarmThroughput updates a given table warm throughput settings.
// Only members where the desired value is strictly greater than the latest
// observed value are included in the request. Sending a value equal to or
// lower than what AWS already reports is at best a no-op and at worst a
// ValidationException (decrease) or InternalFailure (empty struct). Omitting
// a member tells AWS to keep the current value.
func (rm *resourceManager) syncTableWarmThroughput(
	ctx context.Context,
	desired *resource,
	latest *resource,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.syncTableWarmThroughput")
	defer exit(err)

	if desired.ko.Spec.WarmThroughput == nil {
		return nil
	}
	var latestWT *v1alpha1.WarmThroughput
	if latest != nil && latest.ko.Spec.WarmThroughput != nil {
		latestWT = latest.ko.Spec.WarmThroughput
	}
	update := buildWarmThroughputUpdate(desired.ko.Spec.WarmThroughput, latestWT)
	if update == nil {
		return nil
	}
	input := &svcsdk.UpdateTableInput{
		TableName:      aws.String(*desired.ko.Spec.TableName),
		WarmThroughput: update,
	}

	_, err = rm.sdkapi.UpdateTable(ctx, input)
	rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
	if err != nil {
		return err
	}
	return nil
}

// buildWarmThroughputUpdate returns an SDK WarmThroughput containing only the
// members that need an increase (desired > latest). Members where the desired
// value is nil, equal to, or lower than the latest are omitted — AWS keeps the
// current value when a member is absent. Returns nil when no member needs an
// increase; callers must skip the UpdateTable call in that case because sending
// WarmThroughput{} triggers an InternalFailure (500).
func buildWarmThroughputUpdate(
	desired *v1alpha1.WarmThroughput,
	latest *v1alpha1.WarmThroughput,
) *svcsdktypes.WarmThroughput {
	if desired == nil {
		return nil
	}
	out := &svcsdktypes.WarmThroughput{}
	hasField := false
	if int64NeedsIncrease(desired.ReadUnitsPerSecond, latestInt64(latest, true)) {
		out.ReadUnitsPerSecond = desired.ReadUnitsPerSecond
		hasField = true
	}
	if int64NeedsIncrease(desired.WriteUnitsPerSecond, latestInt64(latest, false)) {
		out.WriteUnitsPerSecond = desired.WriteUnitsPerSecond
		hasField = true
	}
	if !hasField {
		return nil
	}
	return out
}

// latestInt64 extracts the read or write member from a possibly-nil
// WarmThroughput.
func latestInt64(wt *v1alpha1.WarmThroughput, read bool) *int64 {
	if wt == nil {
		return nil
	}
	if read {
		return wt.ReadUnitsPerSecond
	}
	return wt.WriteUnitsPerSecond
}

// syncTableProvisionedThroughput updates a given table provisioned throughputs
func (rm *resourceManager) syncTableProvisionedThroughput(
	ctx context.Context,
	r *resource,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.syncTableProvisionedThroughput")
	defer exit(err)

	input := &svcsdk.UpdateTableInput{
		TableName:             aws.String(*r.ko.Spec.TableName),
		ProvisionedThroughput: &svcsdktypes.ProvisionedThroughput{},
	}
	if r.ko.Spec.ProvisionedThroughput != nil {
		if r.ko.Spec.ProvisionedThroughput.ReadCapacityUnits != nil {
			input.ProvisionedThroughput.ReadCapacityUnits = aws.Int64(
				*r.ko.Spec.ProvisionedThroughput.ReadCapacityUnits,
			)
		} else {
			input.ProvisionedThroughput.ReadCapacityUnits = aws.Int64(0)
		}

		if r.ko.Spec.ProvisionedThroughput.WriteCapacityUnits != nil {
			input.ProvisionedThroughput.WriteCapacityUnits = aws.Int64(
				*r.ko.Spec.ProvisionedThroughput.WriteCapacityUnits,
			)
		} else {
			input.ProvisionedThroughput.WriteCapacityUnits = aws.Int64(0)
		}
	} else {
		input.ProvisionedThroughput.ReadCapacityUnits = aws.Int64(0)
		input.ProvisionedThroughput.WriteCapacityUnits = aws.Int64(0)
	}

	_, err = rm.sdkapi.UpdateTable(ctx, input)
	rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
	if err != nil {
		return err
	}
	return err
}

// setResourceAdditionalFields will describe the fields that are not return by
// DescribeTable calls
func (rm *resourceManager) setResourceAdditionalFields(
	ctx context.Context,
	ko *v1alpha1.Table,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.setResourceAdditionalFields")
	defer func(err error) { exit(err) }(err)

	if tags, err := rm.getResourceTagsPagesWithContext(ctx, string(*ko.Status.ACKResourceMetadata.ARN)); err != nil {
		return err
	} else {
		ko.Spec.Tags = tags
	}

	if ttlSpec, err := rm.getResourceTTLWithContext(ctx, ko.Spec.TableName); err != nil {
		return err
	} else {
		ko.Spec.TimeToLive = ttlSpec
	}

	if pitrSpec, err := rm.getResourcePointInTimeRecoveryWithContext(ctx, ko.Spec.TableName); err != nil {
		return err
	} else {
		ko.Spec.ContinuousBackups = pitrSpec
	}

	if ko.Status.ACKResourceMetadata != nil && ko.Status.ACKResourceMetadata.ARN != nil {
		policy, err := rm.getResourcePolicyWithContext(ctx, (*string)(ko.Status.ACKResourceMetadata.ARN))
		if err != nil {
			return err
		}
		ko.Spec.ResourcePolicy = policy
	}

	return nil
}

func customPreCompare(
	delta *ackcompare.Delta,
	a *resource,
	b *resource,
) {
	if ackcompare.HasNilDifference(a.ko.Spec.SSESpecification, b.ko.Spec.SSESpecification) {
		if a.ko.Spec.SSESpecification != nil && b.ko.Spec.SSESpecification == nil {
			if a.ko.Spec.SSESpecification.Enabled != nil && *a.ko.Spec.SSESpecification.Enabled {
				delta.Add(
					"Spec.SSESpecification",
					a.ko.Spec.SSESpecification,
					b.ko.Spec.SSESpecification,
				)
			}
		} else {
			delta.Add("Spec.SSESpecification", a.ko.Spec.SSESpecification, b.ko.Spec.SSESpecification)
		}
	} else if a.ko.Spec.SSESpecification != nil && b.ko.Spec.SSESpecification != nil {
		if ackcompare.HasNilDifference(a.ko.Spec.SSESpecification.Enabled, b.ko.Spec.SSESpecification.Enabled) {
			delta.Add("Spec.SSESpecification.Enabled", a.ko.Spec.SSESpecification.Enabled, b.ko.Spec.SSESpecification.Enabled)
		} else if a.ko.Spec.SSESpecification.Enabled != nil && b.ko.Spec.SSESpecification.Enabled != nil {
			if *a.ko.Spec.SSESpecification.Enabled != *b.ko.Spec.SSESpecification.Enabled {
				delta.Add("Spec.SSESpecification.Enabled", a.ko.Spec.SSESpecification.Enabled, b.ko.Spec.SSESpecification.Enabled)
			}
		}
		if ackcompare.HasNilDifference(a.ko.Spec.SSESpecification.KMSMasterKeyID, b.ko.Spec.SSESpecification.KMSMasterKeyID) {
			if a.ko.Spec.SSESpecification.KMSMasterKeyID != nil {
				delta.Add("Spec.SSESpecification.KMSMasterKeyID", a.ko.Spec.SSESpecification.KMSMasterKeyID, b.ko.Spec.SSESpecification.KMSMasterKeyID)
			}
		} else if a.ko.Spec.SSESpecification.KMSMasterKeyID != nil && b.ko.Spec.SSESpecification.KMSMasterKeyID != nil {
			if *a.ko.Spec.SSESpecification.KMSMasterKeyID != *b.ko.Spec.SSESpecification.KMSMasterKeyID {
				delta.Add("Spec.SSESpecification.KMSMasterKeyID", a.ko.Spec.SSESpecification.KMSMasterKeyID, b.ko.Spec.SSESpecification.KMSMasterKeyID)
			}
		}
		// DynamoDB reports SSEType=KMS whenever SSE is enabled, and KMS is the
		// only supported value, so an unset desired SSEType matches it.
		if ackcompare.HasNilDifference(a.ko.Spec.SSESpecification.SSEType, b.ko.Spec.SSESpecification.SSEType) {
			if a.ko.Spec.SSESpecification.SSEType != nil {
				delta.Add("Spec.SSESpecification.SSEType", a.ko.Spec.SSESpecification.SSEType, b.ko.Spec.SSESpecification.SSEType)
			}
		} else if a.ko.Spec.SSESpecification.SSEType != nil && b.ko.Spec.SSESpecification.SSEType != nil {
			if *a.ko.Spec.SSESpecification.SSEType != *b.ko.Spec.SSESpecification.SSEType {
				delta.Add("Spec.SSESpecification.SSEType", a.ko.Spec.SSESpecification.SSEType, b.ko.Spec.SSESpecification.SSEType)
			}
		}
	}

	if len(a.ko.Spec.KeySchema) != len(b.ko.Spec.KeySchema) {
		delta.Add("Spec.KeySchema", a.ko.Spec.KeySchema, b.ko.Spec.KeySchema)
	} else if a.ko.Spec.KeySchema != nil && b.ko.Spec.KeySchema != nil {
		if !equalKeySchemaArrays(a.ko.Spec.KeySchema, b.ko.Spec.KeySchema) {
			delta.Add("Spec.KeySchema", a.ko.Spec.KeySchema, b.ko.Spec.KeySchema)
		}
	}

	// DynamoDB only stores attribute definitions that are referenced by the
	// table's key schema or by an index. An attribute definition in the desired
	// spec that is referenced by nothing is not a state DynamoDB can represent
	// (UpdateTable only accepts AttributeDefinitions alongside
	// GlobalSecondaryIndexUpdates), so it can never be reconciled. Including it
	// in the delta produces a diff that no update branch can resolve, which
	// requeues the resource forever without ever setting ACK.ResourceSynced=True.
	// See https://github.com/aws-controllers-k8s/community/issues/3011.
	//
	// Compare only the subset of desired attribute definitions that are actually
	// referenced, so an unused leftover definition (e.g. one orphaned by removing
	// the last GSI that referenced it) does not drive a permanent diff.
	referencedAttrDefs := referencedAttributeDefinitions(a)
	if len(referencedAttrDefs) != len(b.ko.Spec.AttributeDefinitions) {
		delta.Add(
			"Spec.AttributeDefinitions",
			a.ko.Spec.AttributeDefinitions,
			b.ko.Spec.AttributeDefinitions,
		)
	} else if referencedAttrDefs != nil && b.ko.Spec.AttributeDefinitions != nil {
		if !equalAttributeDefinitions(referencedAttrDefs, b.ko.Spec.AttributeDefinitions) {
			delta.Add("Spec.AttributeDefinitions", a.ko.Spec.AttributeDefinitions, b.ko.Spec.AttributeDefinitions)
		}
	}

	if len(a.ko.Spec.GlobalSecondaryIndexes) != len(b.ko.Spec.GlobalSecondaryIndexes) {
		delta.Add(
			"Spec.GlobalSecondaryIndexes",
			a.ko.Spec.GlobalSecondaryIndexes,
			b.ko.Spec.GlobalSecondaryIndexes,
		)
	} else if a.ko.Spec.GlobalSecondaryIndexes != nil && b.ko.Spec.GlobalSecondaryIndexes != nil {
		if !equalGlobalSecondaryIndexesArrays(a.ko.Spec.GlobalSecondaryIndexes, b.ko.Spec.GlobalSecondaryIndexes, isGSIProvisionedThroughputManagedByExternalAutoscaler(a.ko)) {
			delta.Add("Spec.GlobalSecondaryIndexes", a.ko.Spec.GlobalSecondaryIndexes, b.ko.Spec.GlobalSecondaryIndexes)
		}
	}

	if len(a.ko.Spec.LocalSecondaryIndexes) != len(b.ko.Spec.LocalSecondaryIndexes) {
		delta.Add(
			"Spec.LocalSecondaryIndexes",
			a.ko.Spec.LocalSecondaryIndexes,
			b.ko.Spec.LocalSecondaryIndexes,
		)
	} else if a.ko.Spec.LocalSecondaryIndexes != nil && b.ko.Spec.LocalSecondaryIndexes != nil {
		if !equalLocalSecondaryIndexesArrays(a.ko.Spec.LocalSecondaryIndexes, b.ko.Spec.LocalSecondaryIndexes) {
			delta.Add("Spec.LocalSecondaryIndexes", a.ko.Spec.LocalSecondaryIndexes, b.ko.Spec.LocalSecondaryIndexes)
		}
	}

	if a.ko.Spec.BillingMode == nil {
		a.ko.Spec.BillingMode = aws.String(string(v1alpha1.BillingMode_PROVISIONED))
	}
	if a.ko.Spec.TableClass == nil {
		a.ko.Spec.TableClass = aws.String(string(v1alpha1.TableClass_STANDARD))
	}
	// See https://github.com/aws-controllers-k8s/community/issues/1595
	if aws.ToString(a.ko.Spec.BillingMode) == string(v1alpha1.BillingMode_PAY_PER_REQUEST) {
		a.ko.Spec.ProvisionedThroughput = nil
	}
	if aws.ToString(b.ko.Spec.BillingMode) == string(v1alpha1.BillingMode_PAY_PER_REQUEST) {
		b.ko.Spec.ProvisionedThroughput = nil
	}

	if warmThroughputNeedsIncrease(a.ko.Spec.WarmThroughput, b.ko.Spec.WarmThroughput) {
		delta.Add("Spec.WarmThroughput", a.ko.Spec.WarmThroughput, b.ko.Spec.WarmThroughput)
	}

	// Check for GSI warm throughput increases separately from the generic GSI
	// equality check, which intentionally excludes warm throughput (AWS sets
	// defaults and may raise values on its own).
	if gsiWarmThroughputNeedsIncrease(a.ko.Spec.GlobalSecondaryIndexes, b.ko.Spec.GlobalSecondaryIndexes) {
		delta.Add("Spec.GlobalSecondaryIndexes.WarmThroughput",
			a.ko.Spec.GlobalSecondaryIndexes, b.ko.Spec.GlobalSecondaryIndexes)
	}

	aTags, _ := convertToOrderedACKTags(a.ko.Spec.Tags)
	bTags, _ := convertToOrderedACKTags(b.ko.Spec.Tags)
	// a = desired, b = latest; GetTagsDifference(from=b, to=a) so that
	// added = keys in desired not in latest, removed = keys in latest not in desired.
	added, _, removed := ackcompare.GetTagsDifference(bTags, aTags)
	if len(added) > 0 || len(removed) > 0 {
		delta.Add("Spec.Tags", a.ko.Spec.Tags, b.ko.Spec.Tags)
	}
	if a.ko.Spec.TimeToLive == nil && b.ko.Spec.TimeToLive != nil {
		a.ko.Spec.TimeToLive = &v1alpha1.TimeToLiveSpecification{
			Enabled: &DefaultTTLEnabledValue,
		}
	}
	if a.ko.Spec.ContinuousBackups == nil && b.ko.Spec.ContinuousBackups != nil &&
		b.ko.Spec.ContinuousBackups.PointInTimeRecoveryEnabled != nil {
		a.ko.Spec.ContinuousBackups = &v1alpha1.PointInTimeRecoverySpecification{
			PointInTimeRecoveryEnabled: &DefaultPITREnabledValue,
		}
	}
	// recoveryPeriodInDays is only meaningful when point-in-time recovery (PITR)
	// is enabled. delta.go generates a HasNilDifference comparison for
	// RecoveryPeriodInDays, so we must normalize the desired (a) value to match
	// the observed (b) value in two situations, otherwise the delta never
	// clears and the resource never reaches ACK.ResourceSynced=True:
	//
	//   1. PITR enabled, recoveryPeriodInDays omitted: AWS fills in a
	//      server-side default. A desired nil vs an observed value would
	//      produce a perpetual delta, so back-fill from b.
	//   2. PITR disabled (nil or false) but the user left a leftover
	//      recoveryPeriodInDays in the spec: the server (DescribeContinuousBackups)
	//      reports no recovery period, so b's value is nil while a still holds
	//      the stale value. Since the write path never sends recoveryPeriodInDays
	//      when PITR is disabled, the field is irrelevant here and must be
	//      normalized out of the comparison (matching whatever b reports).
	if a.ko.Spec.ContinuousBackups != nil && b.ko.Spec.ContinuousBackups != nil {
		pitrEnabled := a.ko.Spec.ContinuousBackups.PointInTimeRecoveryEnabled != nil &&
			*a.ko.Spec.ContinuousBackups.PointInTimeRecoveryEnabled
		if !pitrEnabled || a.ko.Spec.ContinuousBackups.RecoveryPeriodInDays == nil {
			a.ko.Spec.ContinuousBackups.RecoveryPeriodInDays = b.ko.Spec.ContinuousBackups.RecoveryPeriodInDays
		}
	}

	// Handle ReplicaUpdates API comparison
	if len(a.ko.Spec.TableReplicas) != len(b.ko.Spec.TableReplicas) {
		delta.Add("Spec.TableReplicas", a.ko.Spec.TableReplicas, b.ko.Spec.TableReplicas)
	} else if a.ko.Spec.TableReplicas != nil && b.ko.Spec.TableReplicas != nil {
		if !equalReplicaArrays(a.ko.Spec.TableReplicas, b.ko.Spec.TableReplicas) {
			delta.Add("Spec.TableReplicas", a.ko.Spec.TableReplicas, b.ko.Spec.TableReplicas)
		}
	}

	if a.ko.Spec.DeletionProtectionEnabled == nil {
		a.ko.Spec.DeletionProtectionEnabled = aws.Bool(false)
	}

	// Making this field a no-op if user does not set it.
	// This will ensure controller does not act on this field
	// if user is unaware of it.
	if a.ko.Spec.ContributorInsights != nil {
		// latestInsight will always be either ENABLED or DISABLED, since we requeue at readOne if its not
		// either
		desiredInsight, _ := ensureContibutorInsight(a)
		latestInsight, _ := ensureContibutorInsight(b)
		if desiredInsight != latestInsight {
			delta.Add("Spec.ContributorInsights", a.ko.Spec.ContributorInsights, b.ko.Spec.ContributorInsights)
		}
	}
	compareResourcePolicyDocument(delta, a, b)

}

// referencedAttributeDefinitions returns the subset of the resource's desired
// Spec.AttributeDefinitions whose attribute name is referenced by the table's
// key schema or by any global/local secondary index key schema. DynamoDB only
// stores attribute definitions that back a key, so unreferenced definitions are
// not part of the server-side state and must be excluded when diffing against
// the observed resource. See
// https://github.com/aws-controllers-k8s/community/issues/3011.
func referencedAttributeDefinitions(r *resource) []*v1alpha1.AttributeDefinition {
	if r == nil || r.ko == nil {
		return nil
	}
	if len(r.ko.Spec.AttributeDefinitions) == 0 {
		return r.ko.Spec.AttributeDefinitions
	}

	referenced := map[string]struct{}{}
	addKeySchema := func(ks []*v1alpha1.KeySchemaElement) {
		for _, kse := range ks {
			if kse != nil && kse.AttributeName != nil {
				referenced[*kse.AttributeName] = struct{}{}
			}
		}
	}

	addKeySchema(r.ko.Spec.KeySchema)
	for _, gsi := range r.ko.Spec.GlobalSecondaryIndexes {
		if gsi != nil {
			addKeySchema(gsi.KeySchema)
		}
	}
	for _, lsi := range r.ko.Spec.LocalSecondaryIndexes {
		if lsi != nil {
			addKeySchema(lsi.KeySchema)
		}
	}

	filtered := make([]*v1alpha1.AttributeDefinition, 0, len(r.ko.Spec.AttributeDefinitions))
	for _, ad := range r.ko.Spec.AttributeDefinitions {
		if ad == nil || ad.AttributeName == nil {
			continue
		}
		if _, ok := referenced[*ad.AttributeName]; ok {
			filtered = append(filtered, ad)
		}
	}
	return filtered
}

// equalAttributeDefinitions return whether two AttributeDefinition arrays are equal or not.
func equalAttributeDefinitions(a, b []*v1alpha1.AttributeDefinition) bool {
	for _, aElement := range a {
		found := false
		for _, bElement := range b {
			if equalStrings(aElement.AttributeName, bElement.AttributeName) {
				found = true
				if !equalStrings(aElement.AttributeType, bElement.AttributeType) {
					return false
				}
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// equalKeySchemaArrays return whether two KeySchemaElement arrays are equal or not.
func equalKeySchemaArrays(
	a []*v1alpha1.KeySchemaElement,
	b []*v1alpha1.KeySchemaElement,
) bool {
	for _, aElement := range a {
		found := false
		for _, bElement := range b {
			if equalStrings(aElement.AttributeName, bElement.AttributeName) {
				found = true
				if !equalStrings(aElement.KeyType, bElement.KeyType) {
					return false
				}
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// newSDKAttributesDefinition builds a new []*svcsdk.AttributeDefinition
func newSDKAttributesDefinition(ads []*v1alpha1.AttributeDefinition) []svcsdktypes.AttributeDefinition {
	attributeDefintions := []svcsdktypes.AttributeDefinition{}
	for _, ad := range ads {
		attributeDefintion := svcsdktypes.AttributeDefinition{}
		if ad != nil {
			if ad.AttributeName != nil {
				attributeDefintion.AttributeName = aws.String(*ad.AttributeName)
			} else {
				attributeDefintion.AttributeName = aws.String("")
			}
			if ad.AttributeType != nil {
				attributeDefintion.AttributeType = svcsdktypes.ScalarAttributeType(*ad.AttributeType)
			} else {
				attributeDefintion.AttributeType = svcsdktypes.ScalarAttributeType("")
			}
		} else {
			attributeDefintion.AttributeType = svcsdktypes.ScalarAttributeType("")
			attributeDefintion.AttributeName = aws.String("")
		}
		attributeDefintions = append(attributeDefintions, attributeDefintion)
	}
	return attributeDefintions
}

func computeLocalSecondaryIndexDelta(
	a []*v1alpha1.LocalSecondaryIndex,
	b []*v1alpha1.LocalSecondaryIndex,
) (added, updated []*v1alpha1.LocalSecondaryIndex, removed []string) {
	var visitedIndexes []string
loopA:
	for _, aElement := range a {
		visitedIndexes = append(visitedIndexes, *aElement.IndexName)
		for _, bElement := range b {
			if *aElement.IndexName == *bElement.IndexName {
				if !equalLocalSecondaryIndexes(aElement, bElement) {
					updated = append(updated, bElement)
				}
				continue loopA
			}
		}
		removed = append(removed, *aElement.IndexName)

	}
	for _, bElement := range b {
		if !ackutil.InStrings(*bElement.IndexName, visitedIndexes) {
			added = append(added, bElement)
		}
	}
	return added, updated, removed
}

// equalLocalSecondaryIndexesArrays returns true if two LocalSecondaryIndex arrays are equal regardless
// of the order of their elements.
func equalLocalSecondaryIndexesArrays(
	a []*v1alpha1.LocalSecondaryIndex,
	b []*v1alpha1.LocalSecondaryIndex,
) bool {
	added, updated, removed := computeLocalSecondaryIndexDelta(a, b)
	return len(added) == 0 && len(updated) == 0 && len(removed) == 0
}

// equalLocalSecondaryIndexes returns whether two LocalSecondaryIndex objects are
// equal or not.
func equalLocalSecondaryIndexes(
	a *v1alpha1.LocalSecondaryIndex,
	b *v1alpha1.LocalSecondaryIndex,
) bool {
	if ackcompare.HasNilDifference(a.Projection, b.Projection) {
		return false
	}
	if a.Projection != nil && b.Projection != nil {
		if !equalStrings(a.Projection.ProjectionType, b.Projection.ProjectionType) {
			return false
		}
		if !ackcompare.SliceStringPEqual(
			a.Projection.NonKeyAttributes,
			b.Projection.NonKeyAttributes,
		) {
			return false
		}
	}
	if len(a.KeySchema) != len(b.KeySchema) {
		return false
	} else if len(a.KeySchema) > 0 {
		if !equalKeySchemaArrays(a.KeySchema, b.KeySchema) {
			return false
		}
	}
	return true
}

// setContributorInsights retrieves the table's cloudformationInsights
// configuration
func (rm *resourceManager) setContributorInsights(
	ctx context.Context,
	ko *svcapitypes.Table,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.setCloudformationInsights")
	defer func() {
		exit(err)
	}()

	resp, err := rm.sdkapi.DescribeContributorInsights(
		ctx,
		&svcsdk.DescribeContributorInsightsInput{
			TableName: ko.Spec.TableName,
		},
	)
	rm.metrics.RecordAPICall("READ_ONE", "DescribeContributorInsights", err)
	if err != nil {
		return err
	}

	// Only manage ContributorInsights if it is defined
	if ko.Spec.ContributorInsights != nil {
		ko.Spec.ContributorInsights = aws.String(string(resp.ContributorInsightsStatus))
	}

	return nil
}

// ensureContibutorInsight ensures the controller understands ENABLE and ENABLED are the same.
// We choose to return ContributorInsightsAction because that is the enum used to update.
func ensureContibutorInsight(r *resource) (svcsdktypes.ContributorInsightsAction, error) {
	insight := svcsdktypes.ContributorInsightsActionDisable
	if r.ko.Spec.ContributorInsights != nil {
		// We will allow users to provide values ENABLE, ENABLED, DISABLE, DISABLED
		switch *r.ko.Spec.ContributorInsights {
		case string(svcsdktypes.ContributorInsightsActionEnable), string(svcsdktypes.ContributorInsightsStatusEnabled):
			insight = svcsdktypes.ContributorInsightsActionEnable
		case string(svcsdktypes.ContributorInsightsActionDisable), string(svcsdktypes.ContributorInsightsStatusDisabled):
			insight = svcsdktypes.ContributorInsightsActionDisable
		default:
			return "", fmt.Errorf("invalid ContributorInsights value: %s", *r.ko.Spec.ContributorInsights)
		}
	}

	return insight, nil
}

func (rm *resourceManager) updateContributorInsights(
	ctx context.Context,
	r *resource,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.updateCloudformationInsights")
	defer func() {
		exit(err)
	}()

	insight, err := ensureContibutorInsight(r)
	if err != nil {
		return fmt.Errorf("failed preparing contributorInsight: %w", err)
	}

	_, err = rm.sdkapi.UpdateContributorInsights(
		ctx,
		&svcsdk.UpdateContributorInsightsInput{
			TableName:                 r.ko.Spec.TableName,
			ContributorInsightsAction: insight,
		},
	)
	rm.metrics.RecordAPICall("READ_ONE", "UpdateContributorInsights", err)
	if err != nil {
		return err
	}

	return nil
}

// warmThroughputNeedsIncrease returns true if the desired warm throughput has
// a member that is higher than the observed value (or the observed value is
// missing). Warm throughput can only be increased and AWS sets default values
// and may raise them on its own, so a nil desired value (or member) means
// "not managed", and a desired value lower than or equal to the observed value
// is considered in sync.
func warmThroughputNeedsIncrease(
	desired *v1alpha1.WarmThroughput,
	latest *v1alpha1.WarmThroughput,
) bool {
	if desired == nil {
		return false
	}
	if latest == nil {
		return desired.ReadUnitsPerSecond != nil || desired.WriteUnitsPerSecond != nil
	}
	return int64NeedsIncrease(desired.ReadUnitsPerSecond, latest.ReadUnitsPerSecond) ||
		int64NeedsIncrease(desired.WriteUnitsPerSecond, latest.WriteUnitsPerSecond)
}

// int64NeedsIncrease returns true if desired is set and either latest is unset
// or lower than desired.
func int64NeedsIncrease(desired *int64, latest *int64) bool {
	if desired == nil {
		return false
	}
	return latest == nil || *latest < *desired
}

// gsiWarmThroughputNeedsIncrease returns true if any desired GSI's warm
// throughput has a member that needs increasing relative to the matching
// latest GSI. Desired GSIs with no match in latest are skipped: they are
// created by addGSIs, which sets their warm throughput at creation.
func gsiWarmThroughputNeedsIncrease(
	desired []*v1alpha1.GlobalSecondaryIndex,
	latest []*v1alpha1.GlobalSecondaryIndex,
) bool {
	for _, d := range desired {
		if d == nil || d.WarmThroughput == nil || d.IndexName == nil {
			continue
		}
		var latestWT *v1alpha1.WarmThroughput
		found := false
		for _, l := range latest {
			if l != nil && l.IndexName != nil && *l.IndexName == *d.IndexName {
				latestWT = l.WarmThroughput
				found = true
				break
			}
		}
		if !found {
			continue
		}
		if warmThroughputNeedsIncrease(d.WarmThroughput, latestWT) {
			return true
		}
	}
	return false
}

// syncGSIWarmThroughput updates warm throughput for GSIs that need an
// increase. Only one GSI update can be performed per UpdateTable call,
// so this issues one call per GSI and requeues after the first success.
// GSIs not yet in latest are skipped; they are created by addGSIs.
func (rm *resourceManager) syncGSIWarmThroughput(
	ctx context.Context,
	desired *resource,
	latest *resource,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.syncGSIWarmThroughput")
	defer func() { exit(err) }()

	if !canUpdateTableGSIs(latest) {
		return requeueWaitGSIReady
	}

	for _, desiredGSI := range desired.ko.Spec.GlobalSecondaryIndexes {
		if desiredGSI == nil || desiredGSI.WarmThroughput == nil || desiredGSI.IndexName == nil {
			continue
		}
		var latestWT *v1alpha1.WarmThroughput
		found := false
		for _, latestGSI := range latest.ko.Spec.GlobalSecondaryIndexes {
			if latestGSI != nil && latestGSI.IndexName != nil && *latestGSI.IndexName == *desiredGSI.IndexName {
				latestWT = latestGSI.WarmThroughput
				found = true
				break
			}
		}
		if !found {
			continue
		}
		update := buildWarmThroughputUpdate(desiredGSI.WarmThroughput, latestWT)
		if update == nil {
			continue
		}

		input := &svcsdk.UpdateTableInput{
			TableName: aws.String(*desired.ko.Spec.TableName),
			GlobalSecondaryIndexUpdates: []svcsdktypes.GlobalSecondaryIndexUpdate{
				{
					Update: &svcsdktypes.UpdateGlobalSecondaryIndexAction{
						IndexName:      desiredGSI.IndexName,
						WarmThroughput: update,
					},
				},
			},
		}

		_, err = rm.sdkapi.UpdateTable(ctx, input)
		rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
		if err != nil {
			return err
		}
		// Only one GSI update per call; requeue so the next GSI is
		// processed after this one settles.
		return requeueWaitGSIReady
	}
	return nil
}

func getTableProvisionedThroughputManagedByAnnotation(table *svcapitypes.Table) (string, bool) {
	if len(table.Annotations) == 0 {
		return "", false
	}
	managedBy, ok := table.Annotations[svcapitypes.TableProvisionedThroughputManagedByAnnotation]
	return managedBy, ok
}

func isTableProvisionedThroughputManagedByExternalAutoscaler(table *svcapitypes.Table) bool {
	managedBy, ok := getTableProvisionedThroughputManagedByAnnotation(table)
	if !ok {
		return false
	}
	return managedBy == svcapitypes.TableProvisionedThroughputManagedByExternalAutoscaler
}

func isGSIProvisionedThroughputManagedByExternalAutoscaler(table *svcapitypes.Table) bool {
	return table.Annotations[svcapitypes.GSIProvisionedThroughputManagedByAnnotation] == svcapitypes.TableProvisionedThroughputManagedByExternalAutoscaler
}

func customPostCompare(
	delta *ackcompare.Delta,
	a *resource,
	b *resource,
) {
	// We only want to compare the ProvisionedThroughput field if and only if the
	// ProvisionedThroughput is managed by the controller, meaning that in the case
	// where the ProvisionedThroughput is managed by an external entity, we do not
	// want to compare the ProvisionedThroughput field.
	// When managed by an external entity, an annotation is set on the
	// table resource to indicate that the ProvisionedThroughput is managed
	// externally.
	if isTableProvisionedThroughputManagedByExternalAutoscaler(a.ko) && delta.DifferentAt("Spec.ProvisionedThroughput") {
		// We need to unset the ProvisionedThroughput field in the delta so that the
		// controller does not attempt to reconcile it.
		newDiffs := make([]*ackcompare.Difference, 0)
		for _, d := range delta.Differences {
			if !d.Path.Contains("Spec.ProvisionedThroughput") {
				newDiffs = append(newDiffs, d)
			}
		}
		delta.Differences = newDiffs
	}
}
