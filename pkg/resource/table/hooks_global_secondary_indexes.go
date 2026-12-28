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
	"fmt"

	ackcompare "github.com/aws-controllers-k8s/runtime/pkg/compare"
	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	ackrtlog "github.com/aws-controllers-k8s/runtime/pkg/runtime/log"
	ackutil "github.com/aws-controllers-k8s/runtime/pkg/util"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/aws-controllers-k8s/dynamodb-controller/apis/v1alpha1"
)

// canUpdateTableGSIs return true if it's possible to update table GSIs.
// we can only perform one GSI create/update/delete at once. GSIs can be
// updated only when every index is ACTIVE and no index has a warm throughput
// update in progress (a GSI's WarmThroughput.Status can be UPDATING while its
// IndexStatus stays ACTIVE).
func canUpdateTableGSIs(r *resource) bool {
	for _, gsiDescription := range r.ko.Status.GlobalSecondaryIndexesDescriptions {
		if *gsiDescription.IndexStatus != string(svcsdktypes.IndexStatusActive) {
			return false
		}
		if gsiDescription.WarmThroughput != nil && gsiDescription.WarmThroughput.Status != nil &&
			*gsiDescription.WarmThroughput.Status == string(svcsdktypes.IndexStatusUpdating) {
			return false
		}
	}
	return true
}

// computeGlobalSecondaryIndexDelta compares two GlobalSecondaryIndex arrays and
// return three different list containing the added, updated and removed
// GlobalSecondaryIndex. The removed array only contains the IndexName of the
// GlobalSecondaryIndex. When ignoreProvisionedThroughput is true, indexes that
// only differ in ProvisionedThroughput are not reported as updated.
func computeGlobalSecondaryIndexDelta(
	a []*v1alpha1.GlobalSecondaryIndex,
	b []*v1alpha1.GlobalSecondaryIndex,
	ignoreProvisionedThroughput bool,
) (added, updated []*v1alpha1.GlobalSecondaryIndex, removed []string) {
	var visitedIndexes []string
loopA:
	for _, aElement := range a {
		visitedIndexes = append(visitedIndexes, *aElement.IndexName)
		for _, bElement := range b {
			if *aElement.IndexName == *bElement.IndexName {
				if !equalGlobalSecondaryIndexes(aElement, bElement, ignoreProvisionedThroughput) {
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

// equalGlobalSecondaryIndexesArrays returns true if two GlobalSecondaryIndex
// arrays are equal regardless of the order of their elements.
func equalGlobalSecondaryIndexesArrays(
	a []*v1alpha1.GlobalSecondaryIndex,
	b []*v1alpha1.GlobalSecondaryIndex,
	ignoreProvisionedThroughput bool,
) bool {
	added, updated, removed := computeGlobalSecondaryIndexDelta(a, b, ignoreProvisionedThroughput)
	return len(added) == 0 && len(updated) == 0 && len(removed) == 0
}

// equalGlobalSecondaryIndexes returns whether two GlobalSecondaryIndex objects are
// equal or not. ProvisionedThroughput is skipped when ignoreProvisionedThroughput
// is true.
func equalGlobalSecondaryIndexes(
	a *v1alpha1.GlobalSecondaryIndex,
	b *v1alpha1.GlobalSecondaryIndex,
	ignoreProvisionedThroughput bool,
) bool {
	if !ignoreProvisionedThroughput && ackcompare.HasNilDifference(a.ProvisionedThroughput, b.ProvisionedThroughput) {
		if !isPayPerRequestMode(a, b) {
			return false
		}
	}
	if !ignoreProvisionedThroughput && a.ProvisionedThroughput != nil && b.ProvisionedThroughput != nil {
		if !equalInt64s(a.ProvisionedThroughput.ReadCapacityUnits, b.ProvisionedThroughput.ReadCapacityUnits) {
			return false
		}
		if !equalInt64s(a.ProvisionedThroughput.WriteCapacityUnits, b.ProvisionedThroughput.WriteCapacityUnits) {
			return false
		}
	}
	if ackcompare.HasNilDifference(a.OnDemandThroughput, b.OnDemandThroughput) {
		return false
	}
	if a.OnDemandThroughput != nil && b.OnDemandThroughput != nil {
		if !equalInt64s(a.OnDemandThroughput.MaxReadRequestUnits, b.OnDemandThroughput.MaxReadRequestUnits) {
			return false
		}
		if !equalInt64s(a.OnDemandThroughput.MaxWriteRequestUnits, b.OnDemandThroughput.MaxWriteRequestUnits) {
			return false
		}
	}
	if _, differ := gsiImmutableFieldsDiffer(a, b); differ {
		return false
	}
	return true
}

// gsiImmutableFieldsDiffer reports the first field UpdateTable cannot change
// on an existing index (Projection or KeySchema) that differs between a and b.
func gsiImmutableFieldsDiffer(
	a *v1alpha1.GlobalSecondaryIndex,
	b *v1alpha1.GlobalSecondaryIndex,
) (field string, differ bool) {
	if ackcompare.HasNilDifference(a.Projection, b.Projection) {
		return "projection", true
	}
	if a.Projection != nil && b.Projection != nil {
		if !equalStrings(a.Projection.ProjectionType, b.Projection.ProjectionType) {
			return "projection", true
		}
		if !ackcompare.SliceStringPEqual(a.Projection.NonKeyAttributes, b.Projection.NonKeyAttributes) {
			return "projection", true
		}
	}
	if len(a.KeySchema) != len(b.KeySchema) {
		return "keySchema", true
	} else if len(a.KeySchema) > 0 {
		if !equalKeySchemaArrays(a.KeySchema, b.KeySchema) {
			return "keySchema", true
		}
	}
	return "", false
}

// isPayPerRequestMode catches the exceptional case for GSI with PAY_PER_REQUEST billing mode
// if a.ProvisionedThroughput is nil and b.ProvisionedThroughput is not nil but with 0 capacity
// because aws set the default value to 0 for provisioned throughput when billing mode is PAY_PER_REQUEST
// see https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_ProvisionedThroughput.html
func isPayPerRequestMode(desired *v1alpha1.GlobalSecondaryIndex, latest *v1alpha1.GlobalSecondaryIndex) bool {
	if desired.ProvisionedThroughput == nil &&
		latest.ProvisionedThroughput != nil &&
		aws.ToInt64(latest.ProvisionedThroughput.WriteCapacityUnits) == 0 &&
		aws.ToInt64(latest.ProvisionedThroughput.ReadCapacityUnits) == 0 {
		return true
	}

	// this case should not happen with dynamodb request validation, but just in case
	if desired.ProvisionedThroughput != nil &&
		latest.ProvisionedThroughput == nil &&
		aws.ToInt64(desired.ProvisionedThroughput.WriteCapacityUnits) == 0 &&
		aws.ToInt64(desired.ProvisionedThroughput.ReadCapacityUnits) == 0 {
		return true
	}

	return false
}

// Delete GSIs removed in the desired spec.
func (rm *resourceManager) deleteGSIs(
	ctx context.Context,
	desired *resource,
	latest *resource,
	removedGSIs []string,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.deleteGSIs")
	defer func() { exit(err) }()

	if len(removedGSIs) == 0 {
		return nil
	}

	if !canUpdateTableGSIs(latest) {
		return requeueWaitGSIReady
	}

	input := &svcsdk.UpdateTableInput{
		TableName:            aws.String(*latest.ko.Spec.TableName),
		AttributeDefinitions: newSDKAttributesDefinition(desired.ko.Spec.AttributeDefinitions),
	}

	for _, removedGSI := range removedGSIs {
		update := svcsdktypes.GlobalSecondaryIndexUpdate{
			Delete: &svcsdktypes.DeleteGlobalSecondaryIndexAction{
				IndexName: &removedGSI,
			},
		}
		input.GlobalSecondaryIndexUpdates = append(input.GlobalSecondaryIndexUpdates, update)
		// We can only remove, update or add one GSI at once. Hence we return the update call input
		// after we find the first removed GSI.
		break
	}

	_, err = rm.sdkapi.UpdateTable(ctx, input)
	rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
	if err != nil {
		if awsErr, ok := ackerr.AWSError(err); ok &&
			awsErr.ErrorCode() == "LimitExceededException" {
			return requeueWaitGSIReady
		}
		return err
	}

	// Requeue after issuing any GSI deletion, not only when more deletions are
	// queued behind it. The DeleteGlobalSecondaryIndex above puts the table into
	// UPDATING with the removed index still present, so returning nil here lets
	// customUpdateTable fall straight through to syncTable and issue a second
	// UpdateTable against a table mid-delete. Switching billingMode to
	// PROVISIONED in that window is rejected with
	//
	//   ValidationException: One or more parameter values were invalid:
	//   ProvisionedThroughput must be specified for index: <removed index>
	//
	// because the payload is built from the desired spec, which no longer
	// carries the index AWS still sees. ValidationException is a terminal code
	// for this resource, so that leaves the table stuck instead of retrying.
	// Wait for the delete to settle; the next reconcile no longer sees the
	// index as removed and the property update succeeds.
	return requeueWaitGSIReady
}

// Update GSIs changed in the desired spec.
func (rm *resourceManager) updateGSIs(
	ctx context.Context,
	desired *resource,
	latest *resource,
	updatedGSIs []*v1alpha1.GlobalSecondaryIndex,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.updateGSIs")
	defer func() { exit(err) }()

	if len(updatedGSIs) == 0 {
		return nil
	}

	// UpdateGlobalSecondaryIndexAction carries no Projection or KeySchema, so such a change never converges.
	for _, updatedGSI := range updatedGSIs {
		if updatedGSI == nil || updatedGSI.IndexName == nil {
			continue
		}
		for _, latestGSI := range latest.ko.Spec.GlobalSecondaryIndexes {
			if latestGSI == nil || latestGSI.IndexName == nil || *latestGSI.IndexName != *updatedGSI.IndexName {
				continue
			}
			if field, differ := gsiImmutableFieldsDiffer(updatedGSI, latestGSI); differ {
				return ackerr.NewTerminalError(fmt.Errorf(
					"global secondary index %q: %s cannot be changed on an existing index; "+
						"rename the index to replace it, or revert the change",
					*updatedGSI.IndexName, field,
				))
			}
			break
		}
	}

	if !canUpdateTableGSIs(latest) {
		return requeueWaitGSIReady
	}

	throughputManagedExternally := isGSIProvisionedThroughputManagedByExternalAutoscaler(desired.ko)

	// Build one update action per changed index, skipping actions that would
	// carry nothing to change (e.g. provisioned throughput owned by an
	// external autoscaler), which AWS rejects with a ValidationException.
	var pending []*v1alpha1.GlobalSecondaryIndex
	var actions []*svcsdktypes.UpdateGlobalSecondaryIndexAction
	for _, updatedGSI := range updatedGSIs {
		updateAction := &svcsdktypes.UpdateGlobalSecondaryIndexAction{
			IndexName:          aws.String(*updatedGSI.IndexName),
			OnDemandThroughput: newSDKOnDemandThroughput(updatedGSI.OnDemandThroughput),
		}
		// An external autoscaler owns the index capacity, so sending the
		// spec value would undo its last scaling action.
		if !throughputManagedExternally {
			updateAction.ProvisionedThroughput = newSDKProvisionedThroughput(updatedGSI.ProvisionedThroughput)
		}
		if updateAction.ProvisionedThroughput == nil && updateAction.OnDemandThroughput == nil {
			continue
		}
		pending = append(pending, updatedGSI)
		actions = append(actions, updateAction)
	}

	if len(actions) == 0 {
		return nil
	}

	// We can only remove, update or add one GSI at once, so only the first
	// pending update is sent and the rest are left for the next reconcile.
	updatedGSI := pending[0]
	gsiUpdatesInQueue := len(actions) - 1

	input := &svcsdk.UpdateTableInput{
		TableName:            aws.String(*latest.ko.Spec.TableName),
		AttributeDefinitions: newSDKAttributesDefinition(desired.ko.Spec.AttributeDefinitions),
		GlobalSecondaryIndexUpdates: []svcsdktypes.GlobalSecondaryIndexUpdate{{
			Update: actions[0],
		}},
	}

	// AWS requires WarmThroughput to be the only operation in the request
	// for an index, so it is never sent alongside a throughput change.
	// Warm throughput is raised on a later reconcile by
	// syncGSIWarmThroughput; here we only note whether that is needed so
	// we requeue instead of falling through in the same reconcile.
	var latestWT *v1alpha1.WarmThroughput
	for _, latestGSI := range latest.ko.Spec.GlobalSecondaryIndexes {
		if latestGSI != nil && latestGSI.IndexName != nil && *latestGSI.IndexName == *updatedGSI.IndexName {
			latestWT = latestGSI.WarmThroughput
			break
		}
	}
	warmPending := warmThroughputNeedsIncrease(updatedGSI.WarmThroughput, latestWT)

	_, err = rm.sdkapi.UpdateTable(ctx, input)
	rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
	if err != nil {
		if awsErr, ok := ackerr.AWSError(err); ok &&
			awsErr.ErrorCode() == "LimitExceededException" {
			return requeueWaitGSIReady
		}
		return err
	}

	if gsiUpdatesInQueue > 0 || warmPending {
		return requeueWaitGSIReady
	}

	return nil
}

// Add GSIs added in the desired spec.
func (rm *resourceManager) addGSIs(
	ctx context.Context,
	desired *resource,
	latest *resource,
	addedGSIs []*v1alpha1.GlobalSecondaryIndex,
) (err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.addGSIs")
	defer func() { exit(err) }()

	if len(addedGSIs) == 0 {
		return nil
	}

	if !canUpdateTableGSIs(latest) {
		return requeueWaitGSIReady
	}

	gsiCreatesInQueue := len(addedGSIs) - 1

	input := &svcsdk.UpdateTableInput{
		TableName:            aws.String(*latest.ko.Spec.TableName),
		AttributeDefinitions: newSDKAttributesDefinition(desired.ko.Spec.AttributeDefinitions),
	}

	for _, addedGSI := range addedGSIs {
		update := svcsdktypes.GlobalSecondaryIndexUpdate{
			Create: &svcsdktypes.CreateGlobalSecondaryIndexAction{
				IndexName:             aws.String(*addedGSI.IndexName),
				Projection:            newSDKProjection(addedGSI.Projection),
				KeySchema:             newSDKKeySchemaArray(addedGSI.KeySchema),
				OnDemandThroughput:    newSDKOnDemandThroughput(addedGSI.OnDemandThroughput),
				ProvisionedThroughput: newSDKProvisionedThroughput(addedGSI.ProvisionedThroughput),
				WarmThroughput:        newSDKWarmThroughput(addedGSI.WarmThroughput),
			},
		}
		input.GlobalSecondaryIndexUpdates = append(input.GlobalSecondaryIndexUpdates, update)
		// We can only remove, update or add one GSI at once. Hence we return the update call input
		// after we find the first added GSI.
		break
	}

	_, err = rm.sdkapi.UpdateTable(ctx, input)
	rm.metrics.RecordAPICall("UPDATE", "UpdateTable", err)
	if err != nil {
		if awsErr, ok := ackerr.AWSError(err); ok &&
			awsErr.ErrorCode() == "LimitExceededException" {
			return requeueWaitGSIReady
		}
		return err
	}

	if gsiCreatesInQueue > 0 {
		return requeueWaitGSIReady
	}

	return nil
}

// newSDKProvisionedThroughput builds a new *svcsdk.ProvisionedThroughput
func newSDKProvisionedThroughput(pt *v1alpha1.ProvisionedThroughput) *svcsdktypes.ProvisionedThroughput {
	if pt == nil {
		return nil
	}
	provisionedThroughput := &svcsdktypes.ProvisionedThroughput{
		// ref: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_ProvisionedThroughput.html
		// Minimum capacity units is 1 when using provisioned capacity mode
		ReadCapacityUnits:  aws.Int64(1),
		WriteCapacityUnits: aws.Int64(1),
	}
	if pt.ReadCapacityUnits != nil {
		provisionedThroughput.ReadCapacityUnits = aws.Int64(*pt.ReadCapacityUnits)
	}

	if pt.WriteCapacityUnits != nil {
		provisionedThroughput.WriteCapacityUnits = aws.Int64(*pt.WriteCapacityUnits)
	}
	return provisionedThroughput
}

// newSDKProjection builds a new *svcsdk.Projection
func newSDKProjection(p *v1alpha1.Projection) *svcsdktypes.Projection {
	projection := &svcsdktypes.Projection{}
	if p != nil {
		if p.ProjectionType != nil {
			projection.ProjectionType = svcsdktypes.ProjectionType(*p.ProjectionType)
		} else {
			projection.ProjectionType = svcsdktypes.ProjectionType("")
		}
		if p.NonKeyAttributes != nil {
			projection.NonKeyAttributes = aws.ToStringSlice(p.NonKeyAttributes)
		}
	} else {
		projection.ProjectionType = svcsdktypes.ProjectionType("")
		projection.NonKeyAttributes = nil
	}
	return projection
}

// newSDKKeySchemaArray builds a new []*svcsdk.KeySchemaElement
func newSDKKeySchemaArray(kss []*v1alpha1.KeySchemaElement) []svcsdktypes.KeySchemaElement {
	keySchemas := []svcsdktypes.KeySchemaElement{}
	for _, ks := range kss {
		keySchema := svcsdktypes.KeySchemaElement{}
		if ks != nil {
			if ks.AttributeName != nil {
				keySchema.AttributeName = aws.String(*ks.AttributeName)
			} else {
				keySchema.AttributeName = aws.String("")
			}
			if ks.KeyType != nil {
				keySchema.KeyType = svcsdktypes.KeyType(*ks.KeyType)
			} else {
				keySchema.KeyType = svcsdktypes.KeyType("")
			}
		} else {
			keySchema.KeyType = svcsdktypes.KeyType("")
			keySchema.AttributeName = aws.String("")
		}
		keySchemas = append(keySchemas, keySchema)
	}
	return keySchemas
}

// newSDKOnDemandThroughput builds a new *svcsdktypes.OnDemandThroughput
func newSDKOnDemandThroughput(odt *v1alpha1.OnDemandThroughput) *svcsdktypes.OnDemandThroughput {
	if odt == nil {
		return nil
	}
	onDemandThroughput := &svcsdktypes.OnDemandThroughput{}
	if odt.MaxReadRequestUnits != nil {
		onDemandThroughput.MaxReadRequestUnits = aws.Int64(*odt.MaxReadRequestUnits)
	}
	if odt.MaxWriteRequestUnits != nil {
		onDemandThroughput.MaxWriteRequestUnits = aws.Int64(*odt.MaxWriteRequestUnits)
	}
	return onDemandThroughput
}

// newSDKWarmThroughput converts a CRD WarmThroughput to an SDK WarmThroughput
// for use in create operations where the full desired value should be sent.
func newSDKWarmThroughput(wt *v1alpha1.WarmThroughput) *svcsdktypes.WarmThroughput {
	if wt == nil {
		return nil
	}
	out := &svcsdktypes.WarmThroughput{}
	if wt.ReadUnitsPerSecond != nil {
		out.ReadUnitsPerSecond = aws.Int64(*wt.ReadUnitsPerSecond)
	}
	if wt.WriteUnitsPerSecond != nil {
		out.WriteUnitsPerSecond = aws.Int64(*wt.WriteUnitsPerSecond)
	}
	return out
}
