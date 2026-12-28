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
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	ackv1alpha1 "github.com/aws-controllers-k8s/runtime/apis/core/v1alpha1"
	"github.com/aws-controllers-k8s/runtime/pkg/compare"
	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	ackmetrics "github.com/aws-controllers-k8s/runtime/pkg/metrics"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"github.com/aws-controllers-k8s/dynamodb-controller/apis/v1alpha1"
	svcapitypes "github.com/aws-controllers-k8s/dynamodb-controller/apis/v1alpha1"
)

var (
	Tag1 = &v1alpha1.Tag{
		Key:   aws.String("k1"),
		Value: aws.String("v1"),
	}
	Tag2 = &v1alpha1.Tag{
		Key:   aws.String("k2"),
		Value: aws.String("v2"),
	}
	Tag2Updated = &v1alpha1.Tag{
		Key:   aws.String("k2"),
		Value: aws.String("v2-updated"),
	}
	Tag3 = &v1alpha1.Tag{
		Key:   aws.String("k3"),
		Value: aws.String("v3"),
	}
)

func Test_customPreCompare_tags(t *testing.T) {
	tests := []struct {
		name      string
		a         []*v1alpha1.Tag
		b         []*v1alpha1.Tag
		wantDelta bool
	}{
		{
			name:      "nil tags",
			a:         nil,
			b:         nil,
			wantDelta: false,
		},
		{
			name:      "equal tags",
			a:         []*v1alpha1.Tag{Tag1, Tag2},
			b:         []*v1alpha1.Tag{Tag1, Tag2},
			wantDelta: false,
		},
		{
			name:      "equal tags in a different order",
			a:         []*v1alpha1.Tag{Tag2, Tag1},
			b:         []*v1alpha1.Tag{Tag1, Tag2},
			wantDelta: false,
		},
		{
			name:      "tag value updated",
			a:         []*v1alpha1.Tag{Tag1, Tag2Updated},
			b:         []*v1alpha1.Tag{Tag1, Tag2},
			wantDelta: true,
		},
		{
			name:      "tag added",
			a:         []*v1alpha1.Tag{Tag1, Tag3},
			b:         []*v1alpha1.Tag{Tag1},
			wantDelta: true,
		},
		{
			name:      "tag removed",
			a:         []*v1alpha1.Tag{Tag1},
			b:         []*v1alpha1.Tag{Tag1, Tag2},
			wantDelta: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, b := newTestTable(), newTestTable()
			a.ko.Spec.Tags = tt.a
			b.ko.Spec.Tags = tt.b
			delta := compare.NewDelta()
			customPreCompare(delta, a, b)
			require.Equal(t, tt.wantDelta, delta.DifferentAt("Spec.Tags"))
		})
	}
}

// recordingHTTPClient records every request it receives and answers each one
// with the same empty successful response as okHTTPClient.
type recordingHTTPClient struct {
	calls []recordedCall
}

type recordedCall struct {
	target string
	body   []byte
}

func (c *recordingHTTPClient) Do(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	c.calls = append(c.calls, recordedCall{target: req.Header.Get("X-Amz-Target"), body: body})
	return okHTTPClient{}.Do(req)
}

func Test_syncTableTags(t *testing.T) {
	tests := []struct {
		name        string
		latestTags  []*v1alpha1.Tag
		desiredTags []*v1alpha1.Tag
		wantUntag   []string
		wantTag     map[string]string
	}{
		{
			name:        "identical tags issue no API calls",
			latestTags:  []*v1alpha1.Tag{Tag1, Tag2},
			desiredTags: []*v1alpha1.Tag{Tag2, Tag1},
		},
		{
			name:        "removed tag is untagged",
			latestTags:  []*v1alpha1.Tag{Tag1, Tag2},
			desiredTags: []*v1alpha1.Tag{Tag1},
			wantUntag:   []string{"k2"},
		},
		{
			name:        "added tag is tagged",
			latestTags:  []*v1alpha1.Tag{Tag1},
			desiredTags: []*v1alpha1.Tag{Tag1, Tag3},
			wantTag:     map[string]string{"k3": "v3"},
		},
		{
			name:        "updated tag value is re-tagged without untagging",
			latestTags:  []*v1alpha1.Tag{Tag1, Tag2},
			desiredTags: []*v1alpha1.Tag{Tag1, Tag2Updated},
			wantTag:     map[string]string{"k2": "v2-updated"},
		},
		{
			name:        "added, updated and removed tags",
			latestTags:  []*v1alpha1.Tag{Tag1, Tag2},
			desiredTags: []*v1alpha1.Tag{Tag2Updated, Tag3},
			wantUntag:   []string{"k1"},
			wantTag:     map[string]string{"k2": "v2-updated", "k3": "v3"},
		},
		{
			name:        "remove multiple tags verifies UntagResource key order",
			latestTags:  []*v1alpha1.Tag{Tag1, Tag2, Tag3},
			desiredTags: nil,
			wantUntag:   []string{"k1", "k2", "k3"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &recordingHTTPClient{}
			rm := &resourceManager{
				metrics: ackmetrics.NewMetrics("dynamodb"),
				sdkapi: svcsdk.NewFromConfig(aws.Config{
					Region:           "us-west-2",
					Credentials:      fakeCredentialsProvider{},
					HTTPClient:       client,
					RetryMaxAttempts: 1,
				}),
			}
			desired, latest := newTestTable(), newTestTable()
			desired.ko.Spec.Tags = tt.desiredTags
			latest.ko.Spec.Tags = tt.latestTags

			err := rm.syncTableTags(context.Background(), desired, latest)
			require.NoError(t, err)

			var gotUntag []string
			var gotTag map[string]string
			for _, call := range client.calls {
				switch call.target {
				case "DynamoDB_20120810.UntagResource":
					var in struct {
						TagKeys []string
					}
					require.NoError(t, json.Unmarshal(call.body, &in))
					gotUntag = in.TagKeys
				case "DynamoDB_20120810.TagResource":
					var in struct {
						Tags []struct {
							Key   string
							Value string
						}
					}
					require.NoError(t, json.Unmarshal(call.body, &in))
					gotTag = map[string]string{}
					for _, tag := range in.Tags {
						gotTag[tag.Key] = tag.Value
					}
				default:
					t.Fatalf("unexpected API call %q", call.target)
				}
			}
			require.Equal(t, tt.wantUntag, gotUntag)
			require.Equal(t, tt.wantTag, gotTag)
		})
	}
}

func Test_customPreCompare(t *testing.T) {
	t.Run("when billing mode is PAY_PER_REQUEST, ProvisionedThroughput should be nil", func(t *testing.T) {
		a := &resource{ko: &v1alpha1.Table{
			Spec: v1alpha1.TableSpec{
				BillingMode:           aws.String(string(v1alpha1.BillingMode_PAY_PER_REQUEST)),
				ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{},
			},
		}}

		b := &resource{ko: &v1alpha1.Table{
			Spec: v1alpha1.TableSpec{
				BillingMode:           aws.String(string(v1alpha1.BillingMode_PAY_PER_REQUEST)),
				ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{},
			},
		}}
		delta := &compare.Delta{}
		customPreCompare(delta, a, b)
		if a.ko.Spec.ProvisionedThroughput != nil {
			t.Errorf("a.Spec.ProvisionedThroughput should be nil, but got %+v", a.ko.Spec.ProvisionedThroughput)
		}

		if b.ko.Spec.ProvisionedThroughput != nil {
			t.Errorf("b.Spec.ProvisionedThroughput should be nil, but got %+v", a.ko.Spec.ProvisionedThroughput)
		}
	})

	t.Run("GSI ProvisionedThroughput should be equal when nil and 0 capacity", func(t *testing.T) {
		a := &resource{ko: &v1alpha1.Table{
			Spec: v1alpha1.TableSpec{
				BillingMode:           aws.String(string(v1alpha1.BillingMode_PAY_PER_REQUEST)),
				ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{},
				GlobalSecondaryIndexes: []*v1alpha1.GlobalSecondaryIndex{
					{
						IndexName: aws.String("index1"),
						KeySchema: []*v1alpha1.KeySchemaElement{
							{
								AttributeName: aws.String("id"),
								KeyType:       aws.String("HASH"),
							},
							{
								AttributeName: aws.String("email"),
								KeyType:       aws.String("RANGE"),
							},
						},
						Projection: &v1alpha1.Projection{
							ProjectionType: aws.String("ALL"),
						},
						ProvisionedThroughput: nil,
					},
				},
			},
		}}

		b := &resource{ko: &v1alpha1.Table{
			Spec: v1alpha1.TableSpec{
				BillingMode:           aws.String(string(v1alpha1.BillingMode_PAY_PER_REQUEST)),
				ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{},
				GlobalSecondaryIndexes: []*v1alpha1.GlobalSecondaryIndex{
					{
						IndexName: aws.String("index1"),
						KeySchema: []*v1alpha1.KeySchemaElement{
							{
								AttributeName: aws.String("id"),
								KeyType:       aws.String("HASH"),
							},
							{
								AttributeName: aws.String("email"),
								KeyType:       aws.String("RANGE"),
							},
						},
						Projection: &v1alpha1.Projection{
							ProjectionType: aws.String("ALL"),
						},
						ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{
							ReadCapacityUnits:  aws.Int64(0),
							WriteCapacityUnits: aws.Int64(0),
						},
					},
				},
			},
		}}
		delta := &compare.Delta{}
		customPreCompare(delta, a, b)
		require.False(t, delta.DifferentAt("Spec.GlobalSecondaryIndexes"))

		// the following case should not happen, just in case
		c := &resource{ko: &v1alpha1.Table{
			Spec: v1alpha1.TableSpec{
				BillingMode:           aws.String(string(v1alpha1.BillingMode_PAY_PER_REQUEST)),
				ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{},
				GlobalSecondaryIndexes: []*v1alpha1.GlobalSecondaryIndex{
					{
						IndexName: aws.String("index1"),
						KeySchema: []*v1alpha1.KeySchemaElement{
							{
								AttributeName: aws.String("id"),
								KeyType:       aws.String("HASH"),
							},
							{
								AttributeName: aws.String("email"),
								KeyType:       aws.String("RANGE"),
							},
						},
						Projection: &v1alpha1.Projection{
							ProjectionType: aws.String("ALL"),
						},
						ProvisionedThroughput: nil,
					},
				},
			},
		}}

		d := &resource{ko: &v1alpha1.Table{
			Spec: v1alpha1.TableSpec{
				BillingMode:           aws.String(string(v1alpha1.BillingMode_PAY_PER_REQUEST)),
				ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{},
				GlobalSecondaryIndexes: []*v1alpha1.GlobalSecondaryIndex{
					{
						IndexName: aws.String("index1"),
						KeySchema: []*v1alpha1.KeySchemaElement{
							{
								AttributeName: aws.String("id"),
								KeyType:       aws.String("HASH"),
							},
							{
								AttributeName: aws.String("email"),
								KeyType:       aws.String("RANGE"),
							},
						},
						Projection: &v1alpha1.Projection{
							ProjectionType: aws.String("ALL"),
						},
						ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{
							ReadCapacityUnits:  aws.Int64(0),
							WriteCapacityUnits: aws.Int64(0),
						},
					},
				},
			},
		}}
		customPreCompare(delta, c, d)
		require.False(t, delta.DifferentAt("Spec.GlobalSecondaryIndexes"))
	})
}

func Test_customPreCompare_SSESpecification(t *testing.T) {
	newTable := func(sse *v1alpha1.SSESpecification) *resource {
		return &resource{ko: &v1alpha1.Table{
			Spec: v1alpha1.TableSpec{
				TableName:        aws.String("test-table"),
				BillingMode:      aws.String(string(v1alpha1.BillingMode_PAY_PER_REQUEST)),
				SSESpecification: sse,
			},
		}}
	}
	tests := []struct {
		name      string
		desired   *v1alpha1.SSESpecification
		latest    *v1alpha1.SSESpecification
		wantDelta bool
		wantPath  string
	}{
		{
			name:    "unset desired SSEType matches KMS reported by AWS",
			desired: &v1alpha1.SSESpecification{Enabled: aws.Bool(true)},
			latest: &v1alpha1.SSESpecification{
				Enabled: aws.Bool(true),
				SSEType: aws.String("KMS"),
			},
			wantDelta: false,
		},
		{
			name: "set desired SSEType against unset latest is a delta",
			desired: &v1alpha1.SSESpecification{
				Enabled: aws.Bool(true),
				SSEType: aws.String("KMS"),
			},
			latest:    &v1alpha1.SSESpecification{Enabled: aws.Bool(true)},
			wantDelta: true,
			wantPath:  "Spec.SSESpecification.SSEType",
		},
		{
			name: "identical SSE specification is not a delta",
			desired: &v1alpha1.SSESpecification{
				Enabled: aws.Bool(true),
				SSEType: aws.String("KMS"),
			},
			latest: &v1alpha1.SSESpecification{
				Enabled: aws.Bool(true),
				SSEType: aws.String("KMS"),
			},
			wantDelta: false,
		},
		{
			name:      "empty desired SSE specification against nil latest is not a delta",
			desired:   &v1alpha1.SSESpecification{},
			latest:    nil,
			wantDelta: false,
		},
		{
			name:      "desired SSEType only against nil latest is not a delta",
			desired:   &v1alpha1.SSESpecification{SSEType: aws.String("KMS")},
			latest:    nil,
			wantDelta: false,
		},
		{
			name:      "desired KMSMasterKeyID only against nil latest is not a delta",
			desired:   &v1alpha1.SSESpecification{KMSMasterKeyID: aws.String("arn:aws:kms:us-west-2:111122223333:key/abc")},
			latest:    nil,
			wantDelta: false,
		},
		{
			name:      "desired enabled against nil latest is a delta",
			desired:   &v1alpha1.SSESpecification{Enabled: aws.Bool(true)},
			latest:    nil,
			wantDelta: true,
			wantPath:  "Spec.SSESpecification",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			delta := &compare.Delta{}
			require.NotPanics(t, func() {
				customPreCompare(delta, newTable(tt.desired), newTable(tt.latest))
			})
			if tt.wantDelta {
				require.True(t, delta.DifferentAt(tt.wantPath))
			} else {
				require.False(t, delta.DifferentAt("Spec.SSESpecification"))
			}
		})
	}

	t.Run("newResourceDelta: unset desired SSEType produces no delta", func(t *testing.T) {
		a := newTable(&v1alpha1.SSESpecification{Enabled: aws.Bool(true)})
		b := newTable(&v1alpha1.SSESpecification{
			Enabled: aws.Bool(true),
			SSEType: aws.String("KMS"),
		})
		delta := newResourceDelta(a, b)
		require.False(t, delta.DifferentAt("Spec.SSESpecification"))
	})

	t.Run("newResourceDelta: empty desired SSE specification against nil latest produces no delta", func(t *testing.T) {
		var delta *compare.Delta
		require.NotPanics(t, func() {
			delta = newResourceDelta(newTable(&v1alpha1.SSESpecification{}), newTable(nil))
		})
		require.False(t, delta.DifferentAt("Spec.SSESpecification"))
	})
}

func Test_newResourceDelta_customDeltaFunction_AttributeDefinitions(t *testing.T) {
	type args struct {
		a *resource
		b *resource
	}
	tests := []struct {
		name string
		args args
		want bool
	}{
		{
			name: "both desired and latest are nil",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: nil,
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: nil,
						},
					},
				},
			},
			want: true,
		},
		{
			name: "desired is not nil",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							KeySchema: []*v1alpha1.KeySchemaElement{
								{AttributeName: aws.String("externalId"), KeyType: aws.String("HASH")},
							},
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("externalId"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: nil,
						},
					},
				},
			},
			want: false,
		},
		{
			name: "latest is not nil",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: nil,
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("externalId"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "desired and latest are equal",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							KeySchema: []*v1alpha1.KeySchemaElement{
								{AttributeName: aws.String("externalId"), KeyType: aws.String("HASH")},
								{AttributeName: aws.String("id"), KeyType: aws.String("RANGE")},
							},
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("externalId"),
									AttributeType: aws.String("S"),
								},
								{
									AttributeName: aws.String("id"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("id"),
									AttributeType: aws.String("S"),
								},
								{
									AttributeName: aws.String("externalId"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "desired is updated",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							KeySchema: []*v1alpha1.KeySchemaElement{
								{AttributeName: aws.String("externalId"), KeyType: aws.String("HASH")},
								{AttributeName: aws.String("id"), KeyType: aws.String("RANGE")},
							},
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("externalId"),
									AttributeType: aws.String("N"),
								},
								{
									AttributeName: aws.String("id"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("id"),
									AttributeType: aws.String("S"),
								},
								{
									AttributeName: aws.String("externalId"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "removed in desired",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							KeySchema: []*v1alpha1.KeySchemaElement{
								{AttributeName: aws.String("id"), KeyType: aws.String("HASH")},
							},
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("id"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("id"),
									AttributeType: aws.String("S"),
								},
								{
									AttributeName: aws.String("externalId"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "added in desired",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							KeySchema: []*v1alpha1.KeySchemaElement{
								{AttributeName: aws.String("id"), KeyType: aws.String("HASH")},
								{AttributeName: aws.String("externalId"), KeyType: aws.String("RANGE")},
							},
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("id"),
									AttributeType: aws.String("S"),
								},
								{
									AttributeName: aws.String("externalId"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("id"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
			},
			want: false,
		},
		{
			// Regression test for
			// https://github.com/aws-controllers-k8s/community/issues/3011.
			// An attribute definition in the desired spec that is not referenced
			// by the key schema or any index (e.g. orphaned after removing the
			// last GSI that used it) is not part of DynamoDB's server-side state.
			// It must be ignored when diffing, otherwise the resource requeues
			// forever and never reaches ACK.ResourceSynced=True.
			name: "unreferenced attribute definition in desired is ignored",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							KeySchema: []*v1alpha1.KeySchemaElement{
								{AttributeName: aws.String("Bill"), KeyType: aws.String("HASH")},
							},
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("Bill"),
									AttributeType: aws.String("S"),
								},
								{
									AttributeName: aws.String("Customer"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("Bill"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
			},
			want: true,
		},
		{
			// An attribute definition referenced by a GSI (not the table key
			// schema) must still count as referenced, so a real difference is
			// detected.
			name: "attribute referenced only by a GSI is compared",
			args: args{
				a: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							KeySchema: []*v1alpha1.KeySchemaElement{
								{AttributeName: aws.String("Bill"), KeyType: aws.String("HASH")},
							},
							GlobalSecondaryIndexes: []*v1alpha1.GlobalSecondaryIndex{
								{
									IndexName: aws.String("GSI1"),
									KeySchema: []*v1alpha1.KeySchemaElement{
										{AttributeName: aws.String("Customer"), KeyType: aws.String("HASH")},
									},
								},
							},
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("Bill"),
									AttributeType: aws.String("S"),
								},
								{
									AttributeName: aws.String("Customer"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
				b: &resource{
					ko: &v1alpha1.Table{
						Spec: v1alpha1.TableSpec{
							AttributeDefinitions: []*v1alpha1.AttributeDefinition{
								{
									AttributeName: aws.String("Bill"),
									AttributeType: aws.String("S"),
								},
							},
						},
					},
				},
			},
			want: false,
		},
	}

	isEqual := func(delta *compare.Delta) bool {
		return !delta.DifferentAt("Spec.AttributeDefinitions")
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if delta := newResourceDelta(tt.args.a, tt.args.b); isEqual(delta) != tt.want {
				t.Errorf("Compare attribution defintions should be %v", tt.want)
			}
		})
	}
}

const testTableARN = "arn:aws:dynamodb:us-west-2:000000000000:table/test-table"

// validationExceptionHTTPClient answers every request with the 400
// ValidationException that DynamoDB returns for an invalid parameter, so the
// update paths below fail with a real, fully deserialized smithy.APIError
// rather than a hand-rolled stand-in.
type validationExceptionHTTPClient struct{}

func (validationExceptionHTTPClient) Do(*http.Request) (*http.Response, error) {
	body := `{"__type":"com.amazon.coral.validate#ValidationException",` +
		`"message":"Invalid table-class parameter provided. Please try again with a ` +
		`valid table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS]."}`
	return &http.Response{
		StatusCode: http.StatusBadRequest,
		Status:     "400 Bad Request",
		Header: http.Header{
			"Content-Type":     []string{"application/x-amz-json-1.0"},
			"X-Amzn-Errortype": []string{"ValidationException"},
			"X-Amzn-Requestid": []string{"TESTREQUESTID"},
		},
		Body: io.NopCloser(bytes.NewReader([]byte(body))),
	}, nil
}

// fakeCredentialsProvider satisfies the signer without touching the
// environment, a config file, or IMDS. Declared locally rather than using
// aws-sdk-go-v2/credentials, which is only an indirect dependency of this
// module -- importing it would promote it to a direct require and make the
// committed go.mod disagree with `go mod tidy` in the code-gen check.
type fakeCredentialsProvider struct{}

func (fakeCredentialsProvider) Retrieve(context.Context) (aws.Credentials, error) {
	return aws.Credentials{
		AccessKeyID:     "AKIAFAKEFAKEFAKEFAKE",
		SecretAccessKey: "fake",
		Source:          "hooks_test",
	}, nil
}

// newFailingResourceManager returns a resourceManager whose DynamoDB client
// always fails with ValidationException. No real credentials are resolved and
// no network call is made; retries are disabled so each test drives exactly
// one request.
func newFailingResourceManager() *resourceManager {
	return &resourceManager{
		metrics: ackmetrics.NewMetrics("dynamodb"),
		sdkapi: svcsdk.NewFromConfig(aws.Config{
			Region:           "us-west-2",
			Credentials:      fakeCredentialsProvider{},
			HTTPClient:       validationExceptionHTTPClient{},
			RetryMaxAttempts: 1,
		}),
	}
}

// newTestTable builds a minimally valid ACTIVE table resource. Fields that the
// update paths dereference unconditionally (TableName, BillingMode) are always
// populated.
func newTestTable() *resource {
	return &resource{ko: &v1alpha1.Table{
		Spec: v1alpha1.TableSpec{
			TableName:   aws.String("test-table"),
			BillingMode: aws.String("PAY_PER_REQUEST"),
			TableClass:  aws.String("STANDARD"),
		},
		Status: v1alpha1.TableStatus{
			TableStatus: aws.String("ACTIVE"),
			ACKResourceMetadata: &ackv1alpha1.ResourceMetadata{
				ARN: (*ackv1alpha1.AWSResourceName)(aws.String(testTableARN)),
			},
		},
	}}
}

// Test_customUpdateTable_preservesTerminalAWSError asserts that every update
// path in customUpdateTable that wraps an AWS SDK error keeps that error
// reachable through the error chain, so terminalAWSError can still recognize
// the ValidationException listed under generator.yaml's terminal_codes.
//
// Wrapping with %v instead of %w flattens the AWS error to a string and
// defeats the errors.As lookup, which is what caused
// https://github.com/aws-controllers-k8s/community/issues/3006 -- the
// controller reported ACK.Recoverable and retried an invalid update forever.
//
// Each case names the hooks.go wrap site it covers.
func Test_customUpdateTable_preservesTerminalAWSError(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(desired *resource)
		deltaAt string
	}{
		{
			// syncTable -> "cannot update table %w"
			name:    "TableClass update wraps UpdateTable error",
			deltaAt: "Spec.TableClass",
			setup: func(desired *resource) {
				desired.ko.Spec.TableClass = aws.String("NONEXISTENT_CLASS")
			},
		},
		{
			// customUpdateTable -> "cannot update table %w"
			name:    "SSESpecification update wraps UpdateTable error",
			deltaAt: "Spec.SSESpecification",
			setup: func(desired *resource) {
				desired.ko.Spec.SSESpecification = &v1alpha1.SSESpecification{
					Enabled: aws.Bool(true),
					SSEType: aws.String("KMS"),
				}
			},
		},
		{
			// customUpdateTable -> "cannot update table %w"
			name:    "ContinuousBackups update wraps UpdateContinuousBackups error",
			deltaAt: "Spec.ContinuousBackups",
			setup: func(desired *resource) {
				desired.ko.Spec.ContinuousBackups = &v1alpha1.PointInTimeRecoverySpecification{
					PointInTimeRecoveryEnabled: aws.Bool(true),
				}
			},
		},
		{
			// customUpdateTable -> "cannot update table resource policy %w"
			name:    "ResourcePolicy update wraps PutResourcePolicy error",
			deltaAt: "Spec.ResourcePolicy",
			setup: func(desired *resource) {
				desired.ko.Spec.ResourcePolicy = aws.String(`{"Version":"2012-10-17","Statement":[]}`)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rm := newFailingResourceManager()
			desired, latest := newTestTable(), newTestTable()
			tt.setup(desired)

			delta := compare.NewDelta()
			delta.Add(tt.deltaAt, desired, latest)

			_, err := rm.customUpdateTable(context.Background(), desired, latest, delta)
			require.Error(t, err)
			require.True(t, rm.terminalAWSError(err),
				"ValidationException must stay reachable through the wrap for %s; "+
					"wrap the AWS error with %%w, not %%v. got: %v", tt.deltaAt, err)
		})
	}
}

// Test_customUpdateTable_setsTerminalCondition asserts the user-visible
// outcome reported in community#3006: an invalid tableClass update must settle
// on ACK.Terminal, and onError must return ackerr.Terminal so the runtime
// stops requeuing instead of retrying the doomed update forever.
func Test_customUpdateTable_setsTerminalCondition(t *testing.T) {
	rm := newFailingResourceManager()
	desired, latest := newTestTable(), newTestTable()
	desired.ko.Spec.TableClass = aws.String("NONEXISTENT_CLASS")

	delta := compare.NewDelta()
	delta.Add("Spec.TableClass", desired, latest)

	_, err := rm.customUpdateTable(context.Background(), desired, latest, delta)
	require.Error(t, err)

	updated, onErr := rm.onError(latest, err)
	require.Equal(t, ackerr.Terminal, onErr,
		"a terminal AWS error must short-circuit the requeue loop")

	var terminal, recoverable *ackv1alpha1.Condition
	for _, c := range updated.Conditions() {
		switch c.Type {
		case ackv1alpha1.ConditionTypeTerminal:
			terminal = c
		case ackv1alpha1.ConditionTypeRecoverable:
			recoverable = c
		}
	}

	require.NotNil(t, terminal, "ACK.Terminal condition must be set")
	require.Equal(t, corev1.ConditionTrue, terminal.Status)
	require.NotNil(t, terminal.Message)
	require.Contains(t, *terminal.Message, "ValidationException")
	require.Nil(t, recoverable, "ACK.Recoverable must not be set for a terminal error")
}

// okHTTPClient answers every request with an empty successful JSON body, which
// is enough for the SDK to deserialize an UpdateTable response.
type okHTTPClient struct{}

func (okHTTPClient) Do(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header: http.Header{
			"Content-Type":     []string{"application/x-amz-json-1.0"},
			"X-Amzn-Requestid": []string{"TESTREQUESTID"},
		},
		Body: io.NopCloser(bytes.NewReader([]byte(`{}`))),
	}, nil
}

// Test_deleteGSIs_requeuesAfterSingleDelete guards the update ordering in
// customUpdateTable. deleteGSIs used to return nil once it had issued the last
// queued deletion, which let customUpdateTable continue into syncTable and
// issue a second UpdateTable while the table was still UPDATING and the removed
// index still present. AWS rejects that with
//
//	ValidationException: ... ProvisionedThroughput must be specified for index: <name>
//
// which is a terminal code for this resource, so the table would stop
// reconciling instead of retrying. Every successful deletion must requeue.
//
// See https://github.com/aws-controllers-k8s/community/issues/3006
func Test_deleteGSIs_requeuesAfterSingleDelete(t *testing.T) {
	rm := &resourceManager{
		metrics: ackmetrics.NewMetrics("dynamodb"),
		sdkapi: svcsdk.NewFromConfig(aws.Config{
			Region:           "us-west-2",
			Credentials:      fakeCredentialsProvider{},
			HTTPClient:       okHTTPClient{},
			RetryMaxAttempts: 1,
		}),
	}

	activeGSI := func(name string) *v1alpha1.GlobalSecondaryIndexDescription {
		return &v1alpha1.GlobalSecondaryIndexDescription{
			IndexName:   aws.String(name),
			IndexStatus: aws.String("ACTIVE"),
		}
	}

	desired, latest := newTestTable(), newTestTable()
	latest.ko.Status.GlobalSecondaryIndexesDescriptions =
		[]*v1alpha1.GlobalSecondaryIndexDescription{activeGSI("GSI1"), activeGSI("GSI2")}

	// A single removed index: the case that previously returned nil.
	err := rm.deleteGSIs(context.Background(), desired, latest, []string{"GSI2"})
	require.Equal(t, requeueWaitGSIReady, err,
		"a successful GSI deletion must requeue so the table settles before "+
			"customUpdateTable attempts any further table property update")
}

func Test_warmThroughputNeedsIncrease(t *testing.T) {
	wt := func(r, w *int64) *v1alpha1.WarmThroughput {
		return &v1alpha1.WarmThroughput{ReadUnitsPerSecond: r, WriteUnitsPerSecond: w}
	}
	cases := []struct {
		name    string
		desired *v1alpha1.WarmThroughput
		latest  *v1alpha1.WarmThroughput
		want    bool
	}{
		{"desired nil is unmanaged", nil, wt(aws.Int64(12000), aws.Int64(4000)), false},
		{"desired nil latest nil", nil, nil, false},
		{"desired set latest nil", wt(aws.Int64(13000), nil), nil, true},
		{"desired empty latest nil", wt(nil, nil), nil, false},
		{"equal values in sync", wt(aws.Int64(13000), aws.Int64(5000)), wt(aws.Int64(13000), aws.Int64(5000)), false},
		{"AWS raised above desired in sync", wt(aws.Int64(13000), aws.Int64(5000)), wt(aws.Int64(20000), aws.Int64(9000)), false},
		{"read increase needed", wt(aws.Int64(14000), aws.Int64(5000)), wt(aws.Int64(13000), aws.Int64(5000)), true},
		{"write increase needed", wt(nil, aws.Int64(6000)), wt(aws.Int64(13000), aws.Int64(5000)), true},
		{"unset member unmanaged", wt(nil, aws.Int64(5000)), wt(aws.Int64(13000), aws.Int64(5000)), false},
		{"latest member missing", wt(aws.Int64(13000), nil), wt(nil, aws.Int64(5000)), true},
		{"mixed: read increase write decrease", wt(aws.Int64(14000), aws.Int64(3000)), wt(aws.Int64(13000), aws.Int64(5000)), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, warmThroughputNeedsIncrease(tc.desired, tc.latest))
		})
	}
}

func Test_buildWarmThroughputUpdate(t *testing.T) {
	wt := func(r, w *int64) *v1alpha1.WarmThroughput {
		return &v1alpha1.WarmThroughput{ReadUnitsPerSecond: r, WriteUnitsPerSecond: w}
	}
	cases := []struct {
		name    string
		desired *v1alpha1.WarmThroughput
		latest  *v1alpha1.WarmThroughput
		want    *svcsdktypes.WarmThroughput
	}{
		{
			name:    "desired nil returns nil",
			desired: nil,
			latest:  wt(aws.Int64(13000), aws.Int64(5000)),
			want:    nil,
		},
		{
			name:    "latest nil uses desired",
			desired: wt(aws.Int64(14000), aws.Int64(6000)),
			latest:  nil,
			want: &svcsdktypes.WarmThroughput{
				ReadUnitsPerSecond:  aws.Int64(14000),
				WriteUnitsPerSecond: aws.Int64(6000),
			},
		},
		{
			name:    "both desired higher than latest",
			desired: wt(aws.Int64(14000), aws.Int64(6000)),
			latest:  wt(aws.Int64(13000), aws.Int64(5000)),
			want: &svcsdktypes.WarmThroughput{
				ReadUnitsPerSecond:  aws.Int64(14000),
				WriteUnitsPerSecond: aws.Int64(6000),
			},
		},
		{
			name:    "mixed: read increase write skipped",
			desired: wt(aws.Int64(14000), aws.Int64(3000)),
			latest:  wt(aws.Int64(13000), aws.Int64(5000)),
			want: &svcsdktypes.WarmThroughput{
				ReadUnitsPerSecond: aws.Int64(14000),
			},
		},
		{
			name:    "desired field nil omitted from output",
			desired: wt(aws.Int64(14000), nil),
			latest:  wt(aws.Int64(13000), aws.Int64(5000)),
			want: &svcsdktypes.WarmThroughput{
				ReadUnitsPerSecond: aws.Int64(14000),
			},
		},
		{
			name:    "both desired fields nil returns nil",
			desired: wt(nil, nil),
			latest:  wt(aws.Int64(13000), aws.Int64(5000)),
			want:    nil,
		},
		{
			name:    "equal values returns nil",
			desired: wt(aws.Int64(13000), aws.Int64(5000)),
			latest:  wt(aws.Int64(13000), aws.Int64(5000)),
			want:    nil,
		},
		{
			name:    "latest member nil uses desired",
			desired: wt(aws.Int64(14000), aws.Int64(6000)),
			latest:  wt(nil, nil),
			want: &svcsdktypes.WarmThroughput{
				ReadUnitsPerSecond:  aws.Int64(14000),
				WriteUnitsPerSecond: aws.Int64(6000),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := buildWarmThroughputUpdate(tc.desired, tc.latest)
			if tc.want == nil {
				require.Nil(t, got)
			} else {
				require.NotNil(t, got)
				if tc.want.ReadUnitsPerSecond != nil {
					require.NotNil(t, got.ReadUnitsPerSecond)
					require.Equal(t, *tc.want.ReadUnitsPerSecond, *got.ReadUnitsPerSecond)
				} else {
					require.Nil(t, got.ReadUnitsPerSecond)
				}
				if tc.want.WriteUnitsPerSecond != nil {
					require.NotNil(t, got.WriteUnitsPerSecond)
					require.Equal(t, *tc.want.WriteUnitsPerSecond, *got.WriteUnitsPerSecond)
				} else {
					require.Nil(t, got.WriteUnitsPerSecond)
				}
			}
		})
	}
}

func Test_gsiWarmThroughputNeedsIncrease(t *testing.T) {
	wt := func(r, w *int64) *v1alpha1.WarmThroughput {
		return &v1alpha1.WarmThroughput{ReadUnitsPerSecond: r, WriteUnitsPerSecond: w}
	}
	gsi := func(name string, warmTP *v1alpha1.WarmThroughput) *v1alpha1.GlobalSecondaryIndex {
		return &v1alpha1.GlobalSecondaryIndex{IndexName: aws.String(name), WarmThroughput: warmTP}
	}
	cases := []struct {
		name    string
		desired []*v1alpha1.GlobalSecondaryIndex
		latest  []*v1alpha1.GlobalSecondaryIndex
		want    bool
	}{
		{
			name:    "nil desired",
			desired: nil,
			latest:  []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000)))},
			want:    false,
		},
		{
			name:    "no warm throughput on desired GSI",
			desired: []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", nil)},
			latest:  []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000)))},
			want:    false,
		},
		{
			name:    "increase needed on one GSI",
			desired: []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", wt(aws.Int64(14000), aws.Int64(5000)))},
			latest:  []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000)))},
			want:    true,
		},
		{
			name:    "equal values no increase needed",
			desired: []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000)))},
			latest:  []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000)))},
			want:    false,
		},
		{
			name:    "desired lower no increase needed",
			desired: []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", wt(aws.Int64(12000), aws.Int64(5000)))},
			latest:  []*v1alpha1.GlobalSecondaryIndex{gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000)))},
			want:    false,
		},
		{
			name: "one GSI needs increase out of two",
			desired: []*v1alpha1.GlobalSecondaryIndex{
				gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000))),
				gsi("gsi2", wt(aws.Int64(14000), aws.Int64(5000))),
			},
			latest: []*v1alpha1.GlobalSecondaryIndex{
				gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000))),
				gsi("gsi2", wt(aws.Int64(13000), aws.Int64(5000))),
			},
			want: true,
		},
		{
			name:    "new GSI with warm throughput, no matching latest",
			desired: []*v1alpha1.GlobalSecondaryIndex{gsi("gsi-new", wt(aws.Int64(13000), aws.Int64(5000)))},
			latest:  []*v1alpha1.GlobalSecondaryIndex{},
			want:    false,
		},
		{
			name: "one existing GSI in sync and one new GSI",
			desired: []*v1alpha1.GlobalSecondaryIndex{
				gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000))),
				gsi("gsi2", wt(aws.Int64(13000), aws.Int64(5000))),
			},
			latest: []*v1alpha1.GlobalSecondaryIndex{
				gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000))),
			},
			want: false,
		},
		{
			name: "one existing GSI needs increase and one new GSI",
			desired: []*v1alpha1.GlobalSecondaryIndex{
				gsi("gsi1", wt(aws.Int64(14000), aws.Int64(5000))),
				gsi("gsi2", wt(aws.Int64(13000), aws.Int64(5000))),
			},
			latest: []*v1alpha1.GlobalSecondaryIndex{
				gsi("gsi1", wt(aws.Int64(13000), aws.Int64(5000))),
			},
			want: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, gsiWarmThroughputNeedsIncrease(tc.desired, tc.latest))
		})
	}
}

func Test_referencedAttributeDefinitions_nilInputs(t *testing.T) {
	require.Nil(t, referencedAttributeDefinitions(nil),
		"a nil resource must yield nil rather than panic")
	require.Nil(t, referencedAttributeDefinitions(&resource{}),
		"a resource with a nil ko must yield nil rather than panic")
}

// Test_updateGSIs_splitsWarmThroughputFromThroughputUpdate guards against
// sending WarmThroughput in the same UpdateGlobalSecondaryIndexAction as a
// throughput change. AWS rejects that with
//
//	ValidationException: ... WarmThroughput must be the only operation in the request for index: <name>
//
// which is a terminal code for this resource. updateGSIs must send only the
// throughput change and requeue when a warm throughput raise is still pending,
// leaving that raise to syncGSIWarmThroughput on a later reconcile.
func Test_updateGSIs_splitsWarmThroughputFromThroughputUpdate(t *testing.T) {
	wt := func(r, w int64) *v1alpha1.WarmThroughput {
		return &v1alpha1.WarmThroughput{ReadUnitsPerSecond: aws.Int64(r), WriteUnitsPerSecond: aws.Int64(w)}
	}
	gsi := func(rcu, wcu int64, warm *v1alpha1.WarmThroughput) *v1alpha1.GlobalSecondaryIndex {
		return &v1alpha1.GlobalSecondaryIndex{
			IndexName: aws.String("gsi1"),
			ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{
				ReadCapacityUnits:  aws.Int64(rcu),
				WriteCapacityUnits: aws.Int64(wcu),
			},
			WarmThroughput: warm,
		}
	}
	tests := []struct {
		name        string
		desiredWarm *v1alpha1.WarmThroughput
		wantErr     error
	}{
		{
			name:        "warm throughput raise pending requeues",
			desiredWarm: wt(14000, 6000),
			wantErr:     requeueWaitGSIReady,
		},
		{
			name:        "warm throughput unchanged returns nil",
			desiredWarm: wt(13000, 5000),
			wantErr:     nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &recordingHTTPClient{}
			rm := &resourceManager{
				metrics: ackmetrics.NewMetrics("dynamodb"),
				sdkapi: svcsdk.NewFromConfig(aws.Config{
					Region:           "us-west-2",
					Credentials:      fakeCredentialsProvider{},
					HTTPClient:       client,
					RetryMaxAttempts: 1,
				}),
			}
			desired, latest := newTestTable(), newTestTable()
			latest.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{gsi(5, 5, wt(13000, 5000))}
			latest.ko.Status.GlobalSecondaryIndexesDescriptions = []*v1alpha1.GlobalSecondaryIndexDescription{{
				IndexName:   aws.String("gsi1"),
				IndexStatus: aws.String("ACTIVE"),
				WarmThroughput: &v1alpha1.GlobalSecondaryIndexWarmThroughputDescription{
					ReadUnitsPerSecond:  aws.Int64(13000),
					WriteUnitsPerSecond: aws.Int64(5000),
					Status:              aws.String("ACTIVE"),
				},
			}}
			desired.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{gsi(10, 10, tt.desiredWarm)}

			err := rm.updateGSIs(context.Background(), desired, latest, desired.ko.Spec.GlobalSecondaryIndexes)
			require.Equal(t, tt.wantErr, err)

			require.Len(t, client.calls, 1)
			require.Equal(t, "DynamoDB_20120810.UpdateTable", client.calls[0].target)
			var body struct {
				GlobalSecondaryIndexUpdates []struct {
					Update map[string]json.RawMessage
				}
			}
			require.NoError(t, json.Unmarshal(client.calls[0].body, &body))
			require.Len(t, body.GlobalSecondaryIndexUpdates, 1)
			update := body.GlobalSecondaryIndexUpdates[0].Update
			require.Contains(t, update, "ProvisionedThroughput")
			require.NotContains(t, update, "WarmThroughput",
				"WarmThroughput must not be combined with a throughput change for the same index")
		})
	}
}

func Test_compareProvisionedThroughput(t *testing.T) {
	type managementType int
	const (
		managedByDefault managementType = iota
		managedByACKController
		managedByExternalAutoscaler
	)

	// Helper to create table with given throughput parameters
	createTable := func(rpu, wpu *int64) *v1alpha1.Table {
		if rpu == nil && wpu == nil {
			return &v1alpha1.Table{
				Spec: v1alpha1.TableSpec{
					ProvisionedThroughput: nil,
				},
			}
		}
		return &v1alpha1.Table{
			Spec: v1alpha1.TableSpec{
				ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{
					ReadCapacityUnits:  rpu,
					WriteCapacityUnits: wpu,
				},
			},
		}
	}

	// Helper function to apply management type to a table
	applyManagement := func(table *v1alpha1.Table, mgmt managementType) *v1alpha1.Table {
		switch mgmt {
		case managedByACKController:
			if table.Annotations == nil {
				table.Annotations = make(map[string]string)
			}
			table.Annotations[svcapitypes.TableProvisionedThroughputManagedByAnnotation] = svcapitypes.TableProvisionedThroughputManagedByACKController
			return table
		case managedByExternalAutoscaler:
			if table.Annotations == nil {
				table.Annotations = make(map[string]string)
			}
			table.Annotations[svcapitypes.TableProvisionedThroughputManagedByAnnotation] = svcapitypes.TableProvisionedThroughputManagedByExternalAutoscaler
			return table
		default:
			return table // managedByDefault
		}
	}

	tests := []struct {
		name        string
		mgmt        managementType
		aRpu, aWpu  *int64 // Table A provisioned throughput (nil means no throughput spec)
		bRpu, bWpu  *int64 // Table B provisioned throughput (nil means no throughput spec)
		expectDelta bool
	}{
		// ManagedByDefault scenarios
		{"default: both nil ProvisionedThroughput", managedByDefault, nil, nil, nil, nil, false},
		{"default: (a) nil ProvisionedThroughput", managedByDefault, nil, nil, aws.Int64(5), aws.Int64(5), true},
		{"default: (b) nil ProvisionedThroughput", managedByDefault, aws.Int64(5), aws.Int64(5), nil, nil, true},
		{"default: equal ProvisionedThroughput", managedByDefault, aws.Int64(5), aws.Int64(5), aws.Int64(5), aws.Int64(5), false},
		{"default: different ProvisionedThroughput", managedByDefault, aws.Int64(5), aws.Int64(5), aws.Int64(10), aws.Int64(5), true},

		// ManagedByACKController scenarios
		{"ack: both nil ProvisionedThroughput", managedByACKController, nil, nil, nil, nil, false},
		{"ack: (a) nil ProvisionedThroughput", managedByACKController, nil, nil, aws.Int64(5), aws.Int64(5), true},
		{"ack: (b) nil ProvisionedThroughput", managedByACKController, aws.Int64(5), aws.Int64(5), nil, nil, true},
		{"ack: equal ProvisionedThroughput", managedByACKController, aws.Int64(5), aws.Int64(5), aws.Int64(5), aws.Int64(5), false},
		{"ack: different ProvisionedThroughput", managedByACKController, aws.Int64(5), aws.Int64(5), aws.Int64(10), aws.Int64(5), true},

		// ManagedByExternalAutoscaler scenarios (delta should be false for changes)
		{"external: both nil ProvisionedThroughput", managedByExternalAutoscaler, nil, nil, nil, nil, false},
		{"external: (a) nil ProvisionedThroughput", managedByExternalAutoscaler, nil, nil, aws.Int64(5), aws.Int64(5), false},
		{"external: (b) nil ProvisionedThroughput", managedByExternalAutoscaler, aws.Int64(5), aws.Int64(5), nil, nil, false},
		{"external: equal ProvisionedThroughput", managedByExternalAutoscaler, aws.Int64(5), aws.Int64(5), aws.Int64(5), aws.Int64(5), false},
		{"external: different ProvisionedThroughput", managedByExternalAutoscaler, aws.Int64(5), aws.Int64(5), aws.Int64(10), aws.Int64(5), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create tables
			tableA := createTable(tt.aRpu, tt.aWpu)
			tableB := createTable(tt.bRpu, tt.bWpu)

			// Apply management type
			tableA = applyManagement(tableA, tt.mgmt)
			tableB = applyManagement(tableB, tt.mgmt)

			// Test comparison
			delta := newResourceDelta(&resource{tableA}, &resource{tableB})
			if tt.expectDelta != delta.DifferentAt("Spec.ProvisionedThroughput") {
				t.Errorf("customPostCompare() has delta at ProvisionedThroughput = %v, want %v", delta.DifferentAt("Spec.ProvisionedThroughput"), tt.expectDelta)
			}
		})
	}
}

func Test_gsiProvisionedThroughputManagedByExternalAutoscaler(t *testing.T) {
	gsi := func(rcu, wcu int64, maxRead *int64) *v1alpha1.GlobalSecondaryIndex {
		g := &v1alpha1.GlobalSecondaryIndex{
			IndexName: aws.String("gsi1"),
			ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{
				ReadCapacityUnits:  aws.Int64(rcu),
				WriteCapacityUnits: aws.Int64(wcu),
			},
		}
		if maxRead != nil {
			g.OnDemandThroughput = &v1alpha1.OnDemandThroughput{MaxReadRequestUnits: maxRead}
		}
		return g
	}
	tests := []struct {
		name        string
		annotation  string
		desired     *v1alpha1.GlobalSecondaryIndex
		latest      *v1alpha1.GlobalSecondaryIndex
		expectDelta bool
	}{
		{
			name:        "no annotation, throughput drift is reconciled",
			desired:     gsi(5000, 5000, nil),
			latest:      gsi(10, 76, nil),
			expectDelta: true,
		},
		{
			name:        "managed by controller, throughput drift is reconciled",
			annotation:  svcapitypes.TableProvisionedThroughputManagedByACKController,
			desired:     gsi(5000, 5000, nil),
			latest:      gsi(10, 76, nil),
			expectDelta: true,
		},
		{
			name:        "external autoscaler, throughput drift is ignored",
			annotation:  svcapitypes.TableProvisionedThroughputManagedByExternalAutoscaler,
			desired:     gsi(5000, 5000, nil),
			latest:      gsi(10, 76, nil),
			expectDelta: false,
		},
		{
			name:        "external autoscaler, other GSI changes are still reconciled",
			annotation:  svcapitypes.TableProvisionedThroughputManagedByExternalAutoscaler,
			desired:     gsi(5000, 5000, aws.Int64(100)),
			latest:      gsi(10, 76, nil),
			expectDelta: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			desired, latest := newTestTable(), newTestTable()
			if tt.annotation != "" {
				desired.ko.Annotations = map[string]string{
					svcapitypes.GSIProvisionedThroughputManagedByAnnotation: tt.annotation,
				}
			}
			desired.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{tt.desired}
			latest.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{tt.latest}

			delta := newResourceDelta(desired, latest)
			require.Equal(t, tt.expectDelta, delta.DifferentAt("Spec.GlobalSecondaryIndexes"))
		})
	}
}

func Test_updateGSIs_externalAutoscalerOmitsProvisionedThroughput(t *testing.T) {
	client := &recordingHTTPClient{}
	rm := &resourceManager{
		metrics: ackmetrics.NewMetrics("dynamodb"),
		sdkapi: svcsdk.NewFromConfig(aws.Config{
			Region:           "us-west-2",
			Credentials:      fakeCredentialsProvider{},
			HTTPClient:       client,
			RetryMaxAttempts: 1,
		}),
	}
	desired, latest := newTestTable(), newTestTable()
	desired.ko.Annotations = map[string]string{
		svcapitypes.GSIProvisionedThroughputManagedByAnnotation: svcapitypes.TableProvisionedThroughputManagedByExternalAutoscaler,
	}
	latest.ko.Status.GlobalSecondaryIndexesDescriptions = []*v1alpha1.GlobalSecondaryIndexDescription{{
		IndexName:   aws.String("gsi1"),
		IndexStatus: aws.String("ACTIVE"),
	}}
	desired.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{{
		IndexName: aws.String("gsi1"),
		ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(5000),
			WriteCapacityUnits: aws.Int64(5000),
		},
		OnDemandThroughput: &v1alpha1.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(100)},
	}}

	err := rm.updateGSIs(context.Background(), desired, latest, desired.ko.Spec.GlobalSecondaryIndexes)
	require.NoError(t, err)

	require.Len(t, client.calls, 1)
	var body struct {
		GlobalSecondaryIndexUpdates []struct {
			Update map[string]json.RawMessage
		}
	}
	require.NoError(t, json.Unmarshal(client.calls[0].body, &body))
	require.Len(t, body.GlobalSecondaryIndexUpdates, 1)
	update := body.GlobalSecondaryIndexUpdates[0].Update
	require.NotContains(t, update, "ProvisionedThroughput")
	require.Contains(t, update, "OnDemandThroughput")
}

func Test_updateGSIs_skipsEmptyUpdates(t *testing.T) {
	newRM := func(client *recordingHTTPClient) *resourceManager {
		return &resourceManager{
			metrics: ackmetrics.NewMetrics("dynamodb"),
			sdkapi: svcsdk.NewFromConfig(aws.Config{
				Region:           "us-west-2",
				Credentials:      fakeCredentialsProvider{},
				HTTPClient:       client,
				RetryMaxAttempts: 1,
			}),
		}
	}
	projectionOnly := func(name string) *v1alpha1.GlobalSecondaryIndex {
		return &v1alpha1.GlobalSecondaryIndex{
			IndexName: aws.String(name),
			ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{
				ReadCapacityUnits:  aws.Int64(5000),
				WriteCapacityUnits: aws.Int64(5000),
			},
			Projection: &v1alpha1.Projection{ProjectionType: aws.String("ALL")},
		}
	}
	withOnDemand := func(name string) *v1alpha1.GlobalSecondaryIndex {
		g := projectionOnly(name)
		g.OnDemandThroughput = &v1alpha1.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(100)}
		return g
	}
	tests := []struct {
		name          string
		updated       []*v1alpha1.GlobalSecondaryIndex
		wantCalls     int
		wantIndexName string
		wantErr       error
	}{
		{
			name:      "only empty updates sends nothing",
			updated:   []*v1alpha1.GlobalSecondaryIndex{projectionOnly("gsi1"), projectionOnly("gsi2")},
			wantCalls: 0,
			wantErr:   nil,
		},
		{
			name:          "empty update is skipped in favour of the next one",
			updated:       []*v1alpha1.GlobalSecondaryIndex{projectionOnly("gsi1"), withOnDemand("gsi2")},
			wantCalls:     1,
			wantIndexName: "gsi2",
			wantErr:       nil,
		},
		{
			name:          "empty updates do not keep the resource requeued",
			updated:       []*v1alpha1.GlobalSecondaryIndex{withOnDemand("gsi1"), projectionOnly("gsi2")},
			wantCalls:     1,
			wantIndexName: "gsi1",
			wantErr:       nil,
		},
		{
			name:          "remaining non-empty updates requeue",
			updated:       []*v1alpha1.GlobalSecondaryIndex{withOnDemand("gsi1"), withOnDemand("gsi2")},
			wantCalls:     1,
			wantIndexName: "gsi1",
			wantErr:       requeueWaitGSIReady,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &recordingHTTPClient{}
			rm := newRM(client)
			desired, latest := newTestTable(), newTestTable()
			desired.ko.Annotations = map[string]string{
				svcapitypes.GSIProvisionedThroughputManagedByAnnotation: svcapitypes.TableProvisionedThroughputManagedByExternalAutoscaler,
			}
			desired.ko.Spec.GlobalSecondaryIndexes = tt.updated

			err := rm.updateGSIs(context.Background(), desired, latest, tt.updated)
			require.Equal(t, tt.wantErr, err)
			require.Len(t, client.calls, tt.wantCalls)
			if tt.wantCalls == 0 {
				return
			}
			var body struct {
				GlobalSecondaryIndexUpdates []struct {
					Update struct {
						IndexName string
					}
				}
			}
			require.NoError(t, json.Unmarshal(client.calls[0].body, &body))
			require.Len(t, body.GlobalSecondaryIndexUpdates, 1)
			require.Equal(t, tt.wantIndexName, body.GlobalSecondaryIndexUpdates[0].Update.IndexName)
		})
	}
}

// Test_customUpdateTable_requeuesAfterBillingModeChange guards the update
// ordering when switching from PROVISIONED to PAY_PER_REQUEST. Once syncTable
// has issued the billing mode change, no other update may follow in the same
// reconcile: the GSI update for an index that drops its provisioned throughput
// carries nothing to send, and falling through to
// syncTableProvisionedThroughput with an empty spec sends 0 capacity units,
// which AWS rejects with a terminal ValidationException.
func Test_customUpdateTable_requeuesAfterBillingModeChange(t *testing.T) {
	client := &recordingHTTPClient{}
	rm := &resourceManager{
		metrics: ackmetrics.NewMetrics("dynamodb"),
		sdkapi: svcsdk.NewFromConfig(aws.Config{
			Region:           "us-west-2",
			Credentials:      fakeCredentialsProvider{},
			HTTPClient:       client,
			RetryMaxAttempts: 1,
		}),
	}
	desired, latest := newTestTable(), newTestTable()
	latest.ko.Spec.BillingMode = aws.String("PROVISIONED")
	latest.ko.Spec.ProvisionedThroughput = &v1alpha1.ProvisionedThroughput{
		ReadCapacityUnits:  aws.Int64(2),
		WriteCapacityUnits: aws.Int64(2),
	}
	latest.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{{
		IndexName: aws.String("gsi1"),
		ProvisionedThroughput: &v1alpha1.ProvisionedThroughput{
			ReadCapacityUnits:  aws.Int64(2),
			WriteCapacityUnits: aws.Int64(2),
		},
	}}
	latest.ko.Status.GlobalSecondaryIndexesDescriptions = []*v1alpha1.GlobalSecondaryIndexDescription{{
		IndexName:   aws.String("gsi1"),
		IndexStatus: aws.String("ACTIVE"),
	}}
	desired.ko.Spec.BillingMode = aws.String("PAY_PER_REQUEST")
	desired.ko.Spec.ProvisionedThroughput = &v1alpha1.ProvisionedThroughput{}
	desired.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{{
		IndexName: aws.String("gsi1"),
	}}

	delta := compare.NewDelta()
	delta.Add("Spec.BillingMode", desired.ko.Spec.BillingMode, latest.ko.Spec.BillingMode)
	delta.Add("Spec.ProvisionedThroughput", desired.ko.Spec.ProvisionedThroughput, latest.ko.Spec.ProvisionedThroughput)
	delta.Add("Spec.GlobalSecondaryIndexes", desired.ko.Spec.GlobalSecondaryIndexes, latest.ko.Spec.GlobalSecondaryIndexes)

	_, err := rm.customUpdateTable(context.Background(), desired, latest, delta)
	require.Equal(t, requeueWaitWhileUpdating, err)

	require.Len(t, client.calls, 1, "only the billing mode change may be sent in this reconcile")
	var body struct {
		BillingMode           string
		ProvisionedThroughput json.RawMessage
	}
	require.NoError(t, json.Unmarshal(client.calls[0].body, &body))
	require.Equal(t, "PAY_PER_REQUEST", body.BillingMode)
	require.Empty(t, body.ProvisionedThroughput)
}

func newGSIRecordingResourceManager(client *recordingHTTPClient) *resourceManager {
	return &resourceManager{
		metrics: ackmetrics.NewMetrics("dynamodb"),
		sdkapi: svcsdk.NewFromConfig(aws.Config{
			Region:           "us-west-2",
			Credentials:      fakeCredentialsProvider{},
			HTTPClient:       client,
			RetryMaxAttempts: 1,
		}),
	}
}

func newGSIForImmutabilityTest(projectionType string) *v1alpha1.GlobalSecondaryIndex {
	return &v1alpha1.GlobalSecondaryIndex{
		IndexName: aws.String("gsi1"),
		KeySchema: []*v1alpha1.KeySchemaElement{{
			AttributeName: aws.String("PK"),
			KeyType:       aws.String("HASH"),
		}},
		Projection: &v1alpha1.Projection{ProjectionType: aws.String(projectionType)},
	}
}

func Test_updateGSIs_immutableChangeIsTerminal(t *testing.T) {
	tests := []struct {
		name         string
		latest       func() *v1alpha1.GlobalSecondaryIndex
		desired      func() *v1alpha1.GlobalSecondaryIndex
		provisioned  bool
		wantField    string
		wantTerminal bool
	}{
		{
			name:         "projection type change with an empty action",
			latest:       func() *v1alpha1.GlobalSecondaryIndex { return newGSIForImmutabilityTest("KEYS_ONLY") },
			desired:      func() *v1alpha1.GlobalSecondaryIndex { return newGSIForImmutabilityTest("ALL") },
			wantField:    "projection",
			wantTerminal: true,
		},
		{
			name:   "non-key attributes change",
			latest: func() *v1alpha1.GlobalSecondaryIndex { return newGSIForImmutabilityTest("KEYS_ONLY") },
			desired: func() *v1alpha1.GlobalSecondaryIndex {
				g := newGSIForImmutabilityTest("INCLUDE")
				g.Projection.NonKeyAttributes = []*string{aws.String("a1")}
				return g
			},
			wantField:    "projection",
			wantTerminal: true,
		},
		{
			name:   "key schema change",
			latest: func() *v1alpha1.GlobalSecondaryIndex { return newGSIForImmutabilityTest("ALL") },
			desired: func() *v1alpha1.GlobalSecondaryIndex {
				g := newGSIForImmutabilityTest("ALL")
				g.KeySchema[0].AttributeName = aws.String("GSI2PK")
				return g
			},
			wantField:    "keySchema",
			wantTerminal: true,
		},
		{
			name: "projection change on a provisioned index that sends an action",
			latest: func() *v1alpha1.GlobalSecondaryIndex {
				g := newGSIForImmutabilityTest("KEYS_ONLY")
				g.ProvisionedThroughput = &v1alpha1.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(5), WriteCapacityUnits: aws.Int64(5)}
				return g
			},
			desired: func() *v1alpha1.GlobalSecondaryIndex {
				g := newGSIForImmutabilityTest("ALL")
				g.ProvisionedThroughput = &v1alpha1.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(5), WriteCapacityUnits: aws.Int64(5)}
				return g
			},
			provisioned:  true,
			wantField:    "projection",
			wantTerminal: true,
		},
		{
			name: "reordered non-key attributes with a throughput change is not terminal",
			latest: func() *v1alpha1.GlobalSecondaryIndex {
				g := newGSIForImmutabilityTest("INCLUDE")
				g.Projection.NonKeyAttributes = []*string{aws.String("a1"), aws.String("a2")}
				g.OnDemandThroughput = &v1alpha1.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(100)}
				return g
			},
			desired: func() *v1alpha1.GlobalSecondaryIndex {
				g := newGSIForImmutabilityTest("INCLUDE")
				g.Projection.NonKeyAttributes = []*string{aws.String("a2"), aws.String("a1")}
				g.OnDemandThroughput = &v1alpha1.OnDemandThroughput{MaxReadRequestUnits: aws.Int64(200)}
				return g
			},
			wantTerminal: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &recordingHTTPClient{}
			rm := newGSIRecordingResourceManager(client)
			desired, latest := newTestTable(), newTestTable()
			if tt.provisioned {
				desired.ko.Spec.BillingMode = aws.String("PROVISIONED")
				latest.ko.Spec.BillingMode = aws.String("PROVISIONED")
			}
			latest.ko.Status.GlobalSecondaryIndexesDescriptions = []*v1alpha1.GlobalSecondaryIndexDescription{{
				IndexName:   aws.String("gsi1"),
				IndexStatus: aws.String("ACTIVE"),
			}}
			latest.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{tt.latest()}
			desired.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{tt.desired()}

			_, updated, _ := computeGlobalSecondaryIndexDelta(
				latest.ko.Spec.GlobalSecondaryIndexes, desired.ko.Spec.GlobalSecondaryIndexes, false)
			require.Len(t, updated, 1)

			err := rm.updateGSIs(context.Background(), desired, latest, updated)
			if !tt.wantTerminal {
				require.NoError(t, err)
				require.Len(t, client.calls, 1)
				return
			}
			var termErr *ackerr.TerminalError
			require.ErrorAs(t, err, &termErr)
			require.Contains(t, err.Error(), "gsi1")
			require.Contains(t, err.Error(), tt.wantField)
			require.Empty(t, client.calls)
		})
	}
}

func Test_customUpdateTable_gsiProjectionChangeIsTerminal(t *testing.T) {
	client := &recordingHTTPClient{}
	rm := newGSIRecordingResourceManager(client)
	desired, latest := newTestTable(), newTestTable()
	latest.ko.Status.GlobalSecondaryIndexesDescriptions = []*v1alpha1.GlobalSecondaryIndexDescription{{
		IndexName:   aws.String("gsi1"),
		IndexStatus: aws.String("ACTIVE"),
	}}
	latest.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{newGSIForImmutabilityTest("KEYS_ONLY")}
	desired.ko.Spec.GlobalSecondaryIndexes = []*v1alpha1.GlobalSecondaryIndex{newGSIForImmutabilityTest("ALL")}

	delta := compare.NewDelta()
	delta.Add("Spec.GlobalSecondaryIndexes", desired.ko.Spec.GlobalSecondaryIndexes, latest.ko.Spec.GlobalSecondaryIndexes)

	_, err := rm.customUpdateTable(context.Background(), desired, latest, delta)
	require.Error(t, err)
	require.NotEqual(t, requeueWaitWhileUpdating, err)
	require.Empty(t, client.calls)

	updatedRes, onErr := rm.onError(latest, err)
	require.Equal(t, ackerr.Terminal, onErr)
	var terminal *ackv1alpha1.Condition
	for _, c := range updatedRes.Conditions() {
		if c.Type == ackv1alpha1.ConditionTypeTerminal {
			terminal = c
		}
	}
	require.NotNil(t, terminal)
	require.Equal(t, corev1.ConditionTrue, terminal.Status)
	require.NotNil(t, terminal.Message)
	require.Contains(t, *terminal.Message, "gsi1")
}
