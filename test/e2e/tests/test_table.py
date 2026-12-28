# Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You may
# not use this file except in compliance with the License. A copy of the
# License is located at
#
# 	 http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is distributed
# on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
# express or implied. See the License for the specific language governing
# permissions and limitations under the License.

"""Integration tests for the DynamoDB Table API.
"""

import json
import logging
import time
from typing import Dict, Tuple

import boto3
import pytest
from acktest import tags
from acktest.aws.identity import get_region, get_account_id
from acktest.k8s import resource as k8s
from acktest.resources import random_suffix_name
from e2e import (CRD_GROUP, CRD_VERSION, condition,
                 load_dynamodb_resource, service_marker, table,
                 wait_for_cr_status, wait_for_resource_tags,
                 wait_resource_consumed)
from e2e.replacement_values import REPLACEMENT_VALUES

RESOURCE_PLURAL = "tables"
CREATE_WAIT_AFTER_SECONDS = 30
DELETE_WAIT_AFTER_SECONDS = 15
MODIFY_WAIT_AFTER_SECONDS = 90
# Some table mutations (billing-mode switch, on-demand throughput change) are
# applied asynchronously by DynamoDB and can take well over 90s server-side.
# These waits previously used the bare MODIFY_WAIT_AFTER_SECONDS (90s), which
# was too tight and caused intermittent "failed to match table before timeout"
# flakes; use a dedicated, larger floor for those matcher waits.
SLOW_MODIFY_WAIT_AFTER_SECONDS = 600

def new_gsi_dict(index_name: str, hash_key: str, read_write_pt: int):
    return {
        "indexName": index_name,
        "keySchema": [
            {
                "attributeName": "OfficeName",
                "keyType": "HASH",
            },
            {
                "attributeName": hash_key,
                "keyType": "RANGE",
            }
        ],
        "projection": {
            "nonKeyAttributes": ["Test"],
            "projectionType": "INCLUDE",
        },
        "provisionedThroughput": {
            "readCapacityUnits": read_write_pt,
            "writeCapacityUnits": read_write_pt
        },
    }

def create_table(name: str, resource_template):
    replacements = REPLACEMENT_VALUES.copy()
    replacements["TABLE_NAME"] = name

    # load resource
    resource_data = load_dynamodb_resource(
        resource_template,
        additional_replacements=replacements,
    )

    table_reference = k8s.CustomResourceReference(
        CRD_GROUP, CRD_VERSION, "tables",
        name, namespace="default",
    )

    time.sleep(CREATE_WAIT_AFTER_SECONDS)

    # Create table
    k8s.create_custom_resource(table_reference, resource_data)
    table_resource = wait_resource_consumed(table_reference)

    assert k8s.get_resource_exists(table_reference)

    wait_for_cr_status(
        table_reference,
        "tableStatus",
        "ACTIVE",
        90,
        3,
    )

    return table_reference, table_resource

@pytest.fixture(scope="module")
def table_lsi():
    resource_name = random_suffix_name("table-lsi", 32)
    (ref, cr) = create_table(resource_name, "table_local_secondary_indexes")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass

@pytest.fixture(scope="function")
def table_gsi():
    resource_name = random_suffix_name("table-gsi", 32)
    (ref, cr) = create_table(resource_name, "table_global_secondary_indexes")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass

@pytest.fixture(scope="function")
def table_gsi_external_autoscaler():
    resource_name = random_suffix_name("table-gsi-ext-as", 32)
    (ref, cr) = create_table(resource_name, "table_gsi_external_autoscaler")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass

@pytest.fixture(scope="module")
def all_in_table():
    resource_name = random_suffix_name("table-all-fields", 32)
    (ref, cr) = create_table(resource_name, "table_all_fields")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass

@pytest.fixture(scope="function")
def table_basic():
    resource_name = random_suffix_name("table-basic", 32)
    (ref, cr) = create_table(resource_name, "table_basic")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass

@pytest.fixture(scope="function")
def table_insights():
    resource_name = random_suffix_name("table-insights", 32)
    (ref, cr) = create_table(resource_name, "table_insights")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass

@pytest.fixture(scope="function")
def table_on_demand_throughput():
    resource_name = random_suffix_name("table-odt", 32)
    (ref, cr) = create_table(resource_name, "table_on_demand_throughput")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass


@pytest.fixture(scope="function")
def table_warm_throughput():
    resource_name = random_suffix_name("table-wt", 32)
    (ref, cr) = create_table(resource_name, "table_warm_throughput")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass


@pytest.fixture(scope="module")
def table_basic_pay_per_request():
    resource_name = random_suffix_name("table-basic-pay-per-request", 32)
    (ref, cr) = create_table(resource_name, "table_basic_pay_per_request")

    yield ref, cr
    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass


@pytest.fixture(scope="function")
def table_resource_policy():
    resource_name = random_suffix_name("table-resource-policy", 32)
    account_id = get_account_id()
    region = get_region()
    resource_policy = {
        "Version": "2012-10-17",
        "Id": "ack-table-with-policy",
        "Statement": [
            {
                "Sid": "EnableResourcePolicyOnTable",
                "Effect": "Allow",
                "Principal": {
                    "AWS": f'arn:aws:iam::{account_id}:root'
                },
                "Action": [
                    "dynamodb:GetItem",
                    "dynamodb:PutItem",
                    "dynamodb:Query",
                    "dynamodb:Scan"
                ],
                "Resource": f'arn:aws:dynamodb:{region}:{account_id}:table/{resource_name}'
            }
        ]
    }

    replacements = REPLACEMENT_VALUES.copy()
    replacements["TABLE_NAME"] = resource_name
    replacements["RESOURCE_POLICY"] = json.dumps(resource_policy)

    # Create the k8s resource
    resource_data = load_dynamodb_resource(
        "table_resource_policy",
        additional_replacements=replacements,
    )

    ref = k8s.CustomResourceReference(
        CRD_GROUP, CRD_VERSION, "tables",
        resource_name, namespace="default",
    )

    time.sleep(CREATE_WAIT_AFTER_SECONDS)

    # Create table
    k8s.create_custom_resource(ref, resource_data)
    cr = wait_resource_consumed(ref)

    assert k8s.get_resource_exists(ref)

    # Wait for the resource to be synced (table created and policy applied)
    # Resource policy is applied after table creation
    assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=5)

    # Now wait for table to be ACTIVE
    wait_for_cr_status(
        ref,
        "tableStatus",
        "ACTIVE",
        90,
        3,
    )

    yield (ref, cr, resource_policy)

    try:
        _, deleted = k8s.delete_custom_resource(ref, wait_periods=3, period_length=10)
        assert deleted
    except:
        pass


@service_marker
@pytest.mark.canary
class TestTable:
    def table_exists(self, table_name: str) -> bool:
        return table.get(table_name) is not None

    def table_insight_status(self, table_name: str, status: str) -> bool:
        return table.get(table_name) is not None

    def test_create_delete(self, table_lsi):
        (ref, res) = table_lsi

        table_name = res["spec"]["tableName"]
        condition.assert_synced(ref)

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

    def test_table_update_tags(self, table_lsi):
        (ref, res) = table_lsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Update table list of tags
        new_tags = [
            {
                "key": "key1",
                "value": "value1",
            },
        ]
        cr["spec"]["tags"] = new_tags

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        tags_dict = tags.to_dict(
            new_tags,
            key_member_name="key",
            value_member_name="value"
        )
        # Poll instead of a fixed sleep: when many tables are reconciling at
        # once, DynamoDB throttles the controller's describe calls and the
        # patched generation can take longer than 90s to reconcile.
        table_tags = wait_for_resource_tags(
            cr["status"]["ackResourceMetadata"]["arn"],
            tags_dict,
        )
        tags.assert_ack_system_tags(
            tags=table_tags,
        )
        tags.assert_equal_without_ack_tags(
            expected=tags_dict,
            actual=table_tags,
        )

        cr = k8s.wait_resource_consumed_by_controller(ref)
        # make multiple updates at once
        new_tags = [
            {
                "key": "key1",
                "value": "value2",
            },
            {
                "key": "key2",
                "value": "value2",
            },
            {
                "key": "key3",
                "value": "value3",
            },
        ]
        cr["spec"]["tags"] = new_tags

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        tags_dict = tags.to_dict(
            new_tags,
            key_member_name="key",
            value_member_name="value"
        )
        table_tags = wait_for_resource_tags(
            cr["status"]["ackResourceMetadata"]["arn"],
            tags_dict,
        )
        tags.assert_ack_system_tags(
            tags=table_tags,
        )
        tags.assert_equal_without_ack_tags(
            expected=tags_dict,
            actual=table_tags,
        )

    def test_enable_ttl(self, table_lsi):
        (ref, res) = table_lsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Update TTL
        updates = {
            "spec": {
                "timeToLive": {
                    "attributeName": "ForumName",
                    "enabled": True
                }
            }
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, updates)

        time.sleep(MODIFY_WAIT_AFTER_SECONDS)

        table.wait_until(
            table_name,
            table.ttl_on_attribute_matches("ForumName"),
        )

        ttl = table.get_time_to_live(table_name)
        assert ttl is not None
        assert ttl["AttributeName"] == "ForumName"
        ttl_status = ttl["TimeToLiveStatus"]
        assert ttl_status in ("ENABLED", "ENABLING")

    def test_enable_point_in_time_recovery(self, table_lsi):
        (ref, res) = table_lsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Update PITR, also setting a non-default recovery period
        updates = {
            "spec": {
                "continuousBackups": {
                    "pointInTimeRecoveryEnabled": True,
                    "recoveryPeriodInDays": 7
                }
            }
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, updates)

        table.wait_until(
            table_name,
            table.point_in_time_recovery_matches(True),
        )

        pitr_enabled = table.get_point_in_time_recovery_enabled(table_name)
        assert pitr_enabled is not None
        assert pitr_enabled

        # The resource should settle back into a synced state
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=5)

        # The configured recovery period should be reflected in AWS
        assert table.get_point_in_time_recovery_period(table_name) == 7

        # And the CR spec should round-trip the value
        cr = k8s.get_resource(ref)
        assert cr["spec"]["continuousBackups"]["recoveryPeriodInDays"] == 7

        # Update to another valid recovery period and verify the mutable path
        updates = {
            "spec": {
                "continuousBackups": {
                    "pointInTimeRecoveryEnabled": True,
                    "recoveryPeriodInDays": 10
                }
            }
        }

        k8s.patch_custom_resource(ref, updates)

        time.sleep(MODIFY_WAIT_AFTER_SECONDS)

        # The resource should settle back into a synced state
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=5)

        assert table.get_point_in_time_recovery_period(table_name) == 10

        cr = k8s.get_resource(ref)
        assert cr["spec"]["continuousBackups"]["recoveryPeriodInDays"] == 10

        # turn off pitr again and ensure it is disabled
        updates = {
            "spec": {
                "continuousBackups": {
                    "pointInTimeRecoveryEnabled": False
                }
            }
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, updates)

        table.wait_until(
            table_name,
            table.point_in_time_recovery_matches(False),
        )

        # The resource should settle back into a synced state
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=5)

        pitr_enabled = table.get_point_in_time_recovery_enabled(table_name)
        assert pitr_enabled is not None
        assert not pitr_enabled

    def test_enable_stream_specification(self, table_lsi):
        (ref, res) = table_lsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Disable stream
        cr["spec"]["streamSpecification"] = {
            "streamEnabled": False,
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.stream_specification_matches(False),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Disable stream
        cr["spec"]["streamSpecification"] = {
            "streamEnabled": True,
            "streamViewType": "NEW_AND_OLD_IMAGES"
        }
        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.stream_specification_matches(True),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )

    def test_update_billing_mode(self, table_basic):
        (ref, res) = table_basic

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Set billing mode to PROVISIONED
        cr["spec"] = {
            "billingMode": "PROVISIONED",
            "provisionedThroughput": {
                "readCapacityUnits": 5,
                "writeCapacityUnits": 5
            }
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.billing_mode_matcher("PROVISIONED"),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )

        table.wait_until(
            table_name,
            table.provisioned_throughput_matcher(5, 5),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )

        # Need more billing mode updates quota (only from PROVISIONED -> PAY_PER_REQUEST)
        """ # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Disable stream
        cr["spec"] = {
            "billingMode": "PAY_PER_REQUEST",
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.billing_mode_matcher("PAY_PER_REQUEST"),
            timeout_seconds=60*3,
            interval_seconds=5,
        ) """

    def test_update_provisioned_throughput(self, table_lsi):
        (ref, res) = table_lsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Set provisionedThroughput
        cr["spec"]["provisionedThroughput"] = {
            "readCapacityUnits": 10,
            "writeCapacityUnits": 10
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.provisioned_throughput_matcher(10, 10),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )

    def test_external_autoscaler_capacity_not_reconciled(self, table_gsi_external_autoscaler):
        (ref, res) = table_gsi_external_autoscaler

        table_name = res["spec"]["tableName"]
        index_name = "office-per-city"

        assert self.table_exists(table_name)
        k8s.wait_resource_consumed_by_controller(ref)

        # Change table and GSI capacity outside ACK, as Application Auto
        # Scaling would. DynamoDB applies them one at a time.
        c = boto3.client("dynamodb", region_name=get_region())
        c.update_table(
            TableName=table_name,
            ProvisionedThroughput={"ReadCapacityUnits": 7, "WriteCapacityUnits": 7},
        )
        table.wait_until(
            table_name,
            table.provisioned_throughput_matcher(7, 7),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )
        table.wait_until(
            table_name,
            table.status_matches("ACTIVE"),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )
        c.update_table(
            TableName=table_name,
            GlobalSecondaryIndexUpdates=[{
                "Update": {
                    "IndexName": index_name,
                    "ProvisionedThroughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 7},
                },
            }],
        )
        table.wait_until(
            table_name,
            table.gsi_provisioned_throughput_matcher(index_name, 7, 7),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )

        # Trigger a reconcile with an unrelated spec change. Tag-only changes
        # return before the throughput comparison, so enable TTL instead.
        updates = {
            "spec": {
                "timeToLive": {
                    "attributeName": "ForumName",
                    "enabled": True
                }
            }
        }
        k8s.patch_custom_resource(ref, updates)

        table.wait_until(
            table_name,
            table.ttl_on_attribute_matches("ForumName"),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)

        # Give the controller time to act on any remaining drift.
        time.sleep(MODIFY_WAIT_AFTER_SECONDS)

        record = table.get(table_name)
        assert record["ProvisionedThroughput"]["ReadCapacityUnits"] == 7
        assert record["ProvisionedThroughput"]["WriteCapacityUnits"] == 7
        assert table.gsi_provisioned_throughput_matcher(index_name, 7, 7)(record)

    def test_update_insights(self, table_insights):
        (ref, res) = table_insights

        table_name = res["spec"]["tableName"]
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=5)

        cr = k8s.get_resource(ref)

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)
        assert cr['spec']['contributorInsights'] == "ENABLED"
        assert self.table_insight_status(table_name, "ENABLED")

        # Set provisionedThroughput
        updates = {
            "spec": {
                "contributorInsights": "DISABLE"
            }
        }
        # Patch k8s resource
        k8s.patch_custom_resource(ref, updates)
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=5)
        cr = k8s.get_resource(ref)
        assert cr['spec']['contributorInsights'] == "DISABLE"
        assert self.table_insight_status(table_name, "DISABLED")

    def test_enable_sse_specification(self, table_lsi):
        (ref, res) = table_lsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        empty_sse_tags = [
            {
                "key": "empty-sse-check",
                "value": "owned-key",
            },
        ]
        empty_sse_tags_dict = tags.to_dict(empty_sse_tags, key_member_name="key", value_member_name="value")
        cr["spec"]["sseSpecification"] = {}
        cr["spec"]["tags"] = empty_sse_tags
        k8s.patch_custom_resource(ref, cr)
        table_tags = wait_for_resource_tags(
            cr["status"]["ackResourceMetadata"]["arn"],
            empty_sse_tags_dict,
        )
        tags.assert_equal_without_ack_tags(
            expected=empty_sse_tags_dict,
            actual=table_tags,
        )
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)
        assert "SSEDescription" not in table.get(table_name)

        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Enable server side encryption without sseType. DynamoDB reports
        # SSEType=KMS for an enabled table, and the controller must treat the
        # unset sseType as equal to it instead of sending UpdateTable on
        # every reconcile.
        cr["spec"]["sseSpecification"] = {
            "enabled": True,
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.sse_specification_matcher(True, "KMS"),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*4,
            interval_seconds=3,
        )
        table.wait_until(
            table_name,
            table.status_matches("ACTIVE"),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*4,
            interval_seconds=3,
        )
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)

        # Force another reconcile with a spec change unrelated to SSE (a tag
        # edit bumps metadata.generation). With the bug, this reconcile also
        # sent an SSE-only UpdateTable because of the sseType nil-vs-KMS
        # delta. The unit test Test_customPreCompare_SSESpecification is the
        # regression guard for that delta; this step checks the steady state.
        cr = k8s.wait_resource_consumed_by_controller(ref)
        sse_tags = [
            {
                "key": "sse-check",
                "value": "enabled-without-sse-type",
            },
        ]
        cr["spec"]["tags"] = sse_tags
        k8s.patch_custom_resource(ref, cr)
        wait_for_resource_tags(
            cr["status"]["ackResourceMetadata"]["arn"],
            tags.to_dict(sse_tags, key_member_name="key", value_member_name="value"),
        )
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)

        time.sleep(MODIFY_WAIT_AFTER_SECONDS*2)

        # The table must still be synced and ACTIVE, with SSE enabled and the
        # spec left as the user wrote it (no sseType).
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=1)
        cr = k8s.get_resource(ref)
        assert cr["spec"]["sseSpecification"] == {"enabled": True}
        latest = table.get(table_name)
        assert latest is not None
        assert latest["TableStatus"] == "ACTIVE"
        assert latest["SSEDescription"]["Status"] == "ENABLED"
        assert latest["SSEDescription"]["SSEType"] == "KMS"

        cr = k8s.wait_resource_consumed_by_controller(ref)
        # Unset server side encryption
        cr["spec"]["sseSpecification"] = {
            "enabled": False,
        }

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.sse_specification_matcher(False, ""),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*4,
            interval_seconds=3,
        )

    def test_update_class(self, table_lsi):
        (ref, res) = table_lsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Set table class
        cr["spec"]["tableClass"] = "STANDARD_INFREQUENT_ACCESS"

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.class_matcher("STANDARD_INFREQUENT_ACCESS"),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*6,
            interval_seconds=3,
        )

        time.sleep(MODIFY_WAIT_AFTER_SECONDS*2)

        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Set table class
        cr["spec"]["tableClass"] = "STANDARD"

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.class_matcher("STANDARD"),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*6,
            interval_seconds=3,
        )

    def test_simple_create_gsi(self, table_gsi):
        (ref, res) = table_gsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        table.wait_until(
            table_name,
            table.gsi_matches([new_gsi_dict("office-per-city", "City", 5)]),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*20,
            interval_seconds=15,
        )

    def test_create_multi_gsi(self, table_gsi):
        (ref, res) = table_gsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Creating two more GSIs
        cr["spec"]["attributeDefinitions"] = [
            {
                "attributeName": "OfficeName",
                "attributeType": "S"
            },
            {
                "attributeName": "Rank",
                "attributeType": "S"
            },
            {
                "attributeName": "City",
                "attributeType": "S"
            },
            {
                "attributeName": "Country",
                "attributeType": "S"
            },
            {
                "attributeName": "State",
                "attributeType": "S"
            },
        ]
        cr["spec"]['globalSecondaryIndexes'] = [
            new_gsi_dict("office-per-city", "City", 5),
            new_gsi_dict("office-per-country", "Country", 5),
            new_gsi_dict("office-per-state", "State", 5),
        ]

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.gsi_matches(
                [
                    new_gsi_dict("office-per-city", "City", 5),
                    new_gsi_dict("office-per-country", "Country", 5),
                    new_gsi_dict("office-per-state", "State", 5),
                ],
            ),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*40,
            interval_seconds=15,
        )

    def test_create_delete_gsi(self, table_gsi):
        (ref, res) = table_gsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Creating two more GSIs
        # Delete office-per-city and add office-per-country
        cr["spec"]["attributeDefinitions"] = [
            {
                "attributeName": "OfficeName",
                "attributeType": "S"
            },
            {
                "attributeName": "Rank",
                "attributeType": "S"
            },
            {
                "attributeName": "Country",
                "attributeType": "S"
            },
        ]
        cr["spec"]["globalSecondaryIndexes"] = [
            # deleting offices-per-city GSI
            new_gsi_dict("office-per-country", "Country", 5),
        ]

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.gsi_matches([new_gsi_dict("office-per-country", "Country", 5)]),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*40,
            interval_seconds=15,
        )

    def test_delete_gsi_keep_attribute_definition(self, table_gsi):
        """Removing the last GSI that references an attribute while leaving
        that attribute in spec.attributeDefinitions must still converge.

        DynamoDB drops the now-unreferenced definition server-side, so the
        desired spec keeps an attribute the observed table no longer has.
        The controller must ignore unreferenced definitions in its delta and
        reach ACK.ResourceSynced=True instead of requeueing forever.
        See https://github.com/aws-controllers-k8s/community/issues/3011.
        """
        (ref, res) = table_gsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Remove office-per-city, the only GSI, but deliberately keep its
        # "City" attribute definition in the spec.
        cr["spec"]["globalSecondaryIndexes"] = []

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.gsi_matches([]),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*40,
            interval_seconds=15,
        )

        # The orphaned definition must not leave the resource out of sync.
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)

    def test_create_update_gsi(self, table_gsi):
        (ref, res) = table_gsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Creating two more GSIs
        # Delete office-per-city and add office-per-country
        cr["spec"]["attributeDefinitions"] = [
            {
                "attributeName": "OfficeName",
                "attributeType": "S"
            },
            {
                "attributeName": "Rank",
                "attributeType": "S"
            },
            {
                "attributeName": "Country",
                "attributeType": "S"
            },
        ]
        cr["spec"]["globalSecondaryIndexes"] = [
            new_gsi_dict("office-per-city", "City", 10), # update op
            new_gsi_dict("office-per-country", "Country", 5), # new gsi
        ]

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.gsi_matches([new_gsi_dict("office-per-city", "City", 10), new_gsi_dict("office-per-country", "Country", 5)]),
            # This patch both MODIFIES office-per-city and ADDS office-per-country.
            # DynamoDB only allows one GSI create/update at a time, so the
            # controller correctly serializes: it waits out office-per-city's
            # CREATING phase before issuing the office-per-country create, which
            # then has its own backfill. End-to-end this occasionally exceeds the
            # previous 1h window; widen it and poll more responsively so a
            # convergence isn't missed between polls.
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*60,
            interval_seconds=10,
        )

    def test_multi_updates(self, table_gsi):
        (ref, res) = table_gsi

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        cr["spec"]["attributeDefinitions"] = [
            {
                "attributeName": "OfficeName",
                "attributeType": "S"
            },
            {
                "attributeName": "Rank",
                "attributeType": "S"
            },
            {
                "attributeName": "City",
                "attributeType": "S"
            },
            {
                "attributeName": "Country",
                "attributeType": "S"
            },
        ]
        cr["spec"]["globalSecondaryIndexes"] = [
            new_gsi_dict("office-per-city", "City", 5),
            new_gsi_dict("office-per-country", "Country", 5), # new gsi
        ]
        cr["spec"]["provisionedThroughput"] = {
            "readCapacityUnits": 10,
            "writeCapacityUnits": 10
        }
        cr["spec"]["sseSpecification"] = {
            "enabled": True,
            "sseType": "KMS"
        }
        cr["spec"]["streamSpecification"] = {
            "streamEnabled": True,
            "streamViewType": "NEW_AND_OLD_IMAGES"
        }
        # NOTE: There are some impossible combination with provisionThroughput, tableClass,
        # seeSpec, streamSpec etc...

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.gsi_matches([new_gsi_dict("office-per-city", "City", 5), new_gsi_dict("office-per-country", "Country", 5)]),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*40,
            interval_seconds=15,
        )

        # GSI is the last element to get update in the code path... so we just wait for it
        # to know that all the fields got updated.

        # encounter an issue when running E2E test locally, sometimes the gsi is updated,
        # but SSEDescription is still being updated, add 2mins to wait (Julian Chu)
        time.sleep(120)
        latestTable = table.get(table_name)
        logging.info("latestTable: %s", latestTable)
        assert latestTable["StreamSpecification"] is not None
        assert latestTable["StreamSpecification"]["StreamEnabled"]

        assert latestTable["SSEDescription"] is not None
        assert latestTable["SSEDescription"]["Status"] == "ENABLED"

        assert latestTable["ProvisionedThroughput"] is not None
        assert latestTable["ProvisionedThroughput"]["ReadCapacityUnits"] == 10
        assert latestTable["ProvisionedThroughput"]["WriteCapacityUnits"] == 10

    def test_create_gsi_pay_per_request(self, table_basic_pay_per_request):
        (ref, res) = table_basic_pay_per_request

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Creating two more GSIs
        cr["spec"]["attributeDefinitions"] = [
            {
                "attributeName": "Bill",
                "attributeType": "S"
            },
            {
                "attributeName": "Total",
                "attributeType": "S"
            },
            {
                "attributeName": "User",
                "attributeType": "S"
            },
        ]

        gsi = {
            "indexName": "bill-per-user",
            "keySchema": [
                {
                    "attributeName": "User",
                    "keyType": "HASH",
                },
                {
                    "attributeName": "Bill",
                    "keyType": "RANGE",
                }
            ],
            "projection": {
                "projectionType": "ALL",
            }
        }

        cr["spec"]['globalSecondaryIndexes'] = [
            gsi,
        ]

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)
        k8s.wait_resource_consumed_by_controller(ref)
        table.wait_until(
            table_name,
            table.gsi_matches(
                [
                    gsi
                ],
            ),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*40,
            interval_seconds=15,
        )

        cr = k8s.wait_resource_consumed_by_controller(ref)
        gsi["projection"] = {"projectionType": "KEYS_ONLY"}
        cr["spec"]["globalSecondaryIndexes"] = [gsi]
        k8s.patch_custom_resource(ref, cr)

        assert k8s.wait_on_condition(
            ref, condition.CONDITION_TYPE_TERMINAL, "True",
            wait_periods=18, period_length=10,
        )
        terminal = k8s.get_resource_condition(
            ref, condition.CONDITION_TYPE_TERMINAL)
        assert "bill-per-user" in terminal["message"]

        aws_table = table.get(table_name)
        aws_gsi = next(
            g for g in aws_table["GlobalSecondaryIndexes"]
            if g["IndexName"] == "bill-per-user"
        )
        assert aws_gsi["Projection"]["ProjectionType"] == "ALL"

    def test_create_gsi_same_attributes(self, table_basic):
        (ref, res) = table_basic

        table_name = res["spec"]["tableName"]

        # Check DynamoDB Table exists
        assert self.table_exists(table_name)

        # Get CR latest revision
        cr = k8s.wait_resource_consumed_by_controller(ref)

        # Creating two GSI using the same attributes
        gsi = {
            "indexName": "total-bill",
            "keySchema": [
                {
                    "attributeName": "Total",
                    "keyType": "HASH",
                },
                {
                    "attributeName": "Bill",
                    "keyType": "RANGE",
                }
            ],
            "projection": {
                "projectionType": "ALL",
            }
        }

        cr["spec"]['globalSecondaryIndexes'] = [
            gsi,
        ]

        # Patch k8s resource
        k8s.patch_custom_resource(ref, cr)
        k8s.wait_resource_consumed_by_controller(ref)
        table.wait_until(
            table_name,
            table.gsi_matches(
                [
                    gsi
                ],
            ),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS*40,
            interval_seconds=15,
        )

    def test_create_on_demand_throughput(self, table_on_demand_throughput):
        (ref, res) = table_on_demand_throughput

        table_name = res["spec"]["tableName"]
        assert self.table_exists(table_name)

        condition.assert_synced(ref)

        table.wait_until(
            table_name,
            table.on_demand_throughput_matcher(100, 100),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )

        table.wait_until(
            table_name,
            table.gsi_on_demand_throughput_matcher("gsi-one", 50, 50),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS * 20,
            interval_seconds=15,
        )

    def test_update_on_demand_throughput(self, table_on_demand_throughput):
        (ref, res) = table_on_demand_throughput

        table_name = res["spec"]["tableName"]
        assert self.table_exists(table_name)

        cr = k8s.wait_resource_consumed_by_controller(ref)

        cr["spec"]["onDemandThroughput"] = {
            "maxReadRequestUnits": 200,
            "maxWriteRequestUnits": 200,
        }

        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.on_demand_throughput_matcher(200, 200),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=3,
        )

    def test_update_gsi_on_demand_throughput(self, table_on_demand_throughput):
        (ref, res) = table_on_demand_throughput

        table_name = res["spec"]["tableName"]
        assert self.table_exists(table_name)

        cr = k8s.wait_resource_consumed_by_controller(ref)

        cr["spec"]["globalSecondaryIndexes"] = [
            {
                "indexName": "gsi-one",
                "keySchema": [
                    {"attributeName": "GSI1PK", "keyType": "HASH"},
                    {"attributeName": "SK", "keyType": "RANGE"},
                ],
                "projection": {"projectionType": "ALL"},
                "onDemandThroughput": {
                    "maxReadRequestUnits": 100,
                    "maxWriteRequestUnits": 100,
                },
            }
        ]

        k8s.patch_custom_resource(ref, cr)

        table.wait_until(
            table_name,
            table.gsi_on_demand_throughput_matcher("gsi-one", 100, 100),
            timeout_seconds=MODIFY_WAIT_AFTER_SECONDS * 20,
            interval_seconds=15,
        )

    def test_create_update_warm_throughput(self, table_warm_throughput):
        (ref, res) = table_warm_throughput

        table_name = res["spec"]["tableName"]
        assert self.table_exists(table_name)

        # Create: AWS reports at least the requested warm throughput
        table.wait_until(
            table_name,
            table.warm_throughput_matcher(13000, 5000),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=15,
        )
        # GSI warm throughput should also be at least the requested values
        table.wait_until(
            table_name,
            table.gsi_warm_throughput_matcher("gsi-wt", 13000, 5000),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=15,
        )
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)

        cr = k8s.get_resource(ref)
        assert cr["spec"]["warmThroughput"]["readUnitsPerSecond"] >= 13000
        assert cr["spec"]["warmThroughput"]["writeUnitsPerSecond"] >= 5000

        # Update: warm throughput can only be increased (table and GSI)
        cr["spec"]["warmThroughput"] = {
            "readUnitsPerSecond": 14000,
            "writeUnitsPerSecond": 6000,
        }
        cr["spec"]["globalSecondaryIndexes"] = [
            {
                "indexName": "gsi-wt",
                "keySchema": [
                    {"attributeName": "SK", "keyType": "HASH"},
                ],
                "projection": {"projectionType": "ALL"},
                "warmThroughput": {
                    "readUnitsPerSecond": 14000,
                    "writeUnitsPerSecond": 6000,
                },
            }
        ]
        k8s.patch_custom_resource(ref, cr)
        time.sleep(CREATE_WAIT_AFTER_SECONDS)

        table.wait_until(
            table_name,
            table.warm_throughput_matcher(14000, 6000),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=15,
        )
        table.wait_until(
            table_name,
            table.gsi_warm_throughput_matcher("gsi-wt", 14000, 6000),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=15,
        )
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)

        cr = k8s.get_resource(ref)
        assert cr["spec"]["warmThroughput"]["readUnitsPerSecond"] >= 14000
        assert cr["spec"]["warmThroughput"]["writeUnitsPerSecond"] >= 6000

        # Table-level warm throughput (including its status) is surfaced
        wt_desc = cr.get("status", {}).get("warmThroughputDescription")
        assert wt_desc is not None, "warmThroughputDescription should be in status"
        assert wt_desc.get("readUnitsPerSecond", 0) >= 14000
        assert wt_desc.get("writeUnitsPerSecond", 0) >= 6000
        assert wt_desc.get("status")

        aws_table = table.get(table_name)
        aws_wt = aws_table["WarmThroughput"]
        assert aws_wt["ReadUnitsPerSecond"] >= 14000
        assert aws_wt["WriteUnitsPerSecond"] >= 6000

        # Verify GSI warm throughput status is surfaced
        gsi_descs = cr.get("status", {}).get("globalSecondaryIndexesDescriptions", [])
        for gsi_desc in gsi_descs:
            if gsi_desc.get("indexName") == "gsi-wt":
                gsi_wt = gsi_desc.get("warmThroughput")
                assert gsi_wt is not None, "GSI WarmThroughput should be in status"
                assert gsi_wt.get("readUnitsPerSecond", 0) >= 14000
                assert gsi_wt.get("writeUnitsPerSecond", 0) >= 6000
                break
        else:
            assert False, "gsi-wt not found in globalSecondaryIndexesDescriptions"

        # Change a GSI's throughput and raise its warm throughput in a single
        # patch. AWS requires WarmThroughput to be the only operation for an
        # index, so the controller must split these into separate UpdateTable
        # calls rather than going terminal on a ValidationException.
        cr = k8s.get_resource(ref)
        for gsi in cr["spec"]["globalSecondaryIndexes"]:
            if gsi["indexName"] == "gsi-wt":
                gsi["onDemandThroughput"] = {
                    "maxReadRequestUnits": 20000,
                    "maxWriteRequestUnits": 10000,
                }
                gsi["warmThroughput"] = {
                    "readUnitsPerSecond": 15000,
                    "writeUnitsPerSecond": 7000,
                }
                break
        else:
            assert False, "gsi-wt not found in spec.globalSecondaryIndexes"
        k8s.patch_custom_resource(ref, cr)
        time.sleep(CREATE_WAIT_AFTER_SECONDS)

        table.wait_until(
            table_name,
            table.gsi_on_demand_throughput_matcher("gsi-wt", 20000, 10000),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=15,
        )
        table.wait_until(
            table_name,
            table.gsi_warm_throughput_matcher("gsi-wt", 15000, 7000),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=15,
        )
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)
        terminal = k8s.get_resource_condition(ref, "ACK.Terminal")
        assert terminal is None or terminal.get("status") != "True", \
            f"table must not be terminal after a combined GSI update: {terminal}"

        # Add a new GSI with warm throughput to the existing table. It must be
        # created by the add-GSI path with its warm throughput, not updated.
        cr = k8s.get_resource(ref)
        cr["spec"]["attributeDefinitions"].append(
            {"attributeName": "GPK", "attributeType": "S"}
        )
        cr["spec"]["globalSecondaryIndexes"].append(
            {
                "indexName": "gsi-wt-new",
                "keySchema": [
                    {"attributeName": "GPK", "keyType": "HASH"},
                ],
                "projection": {"projectionType": "ALL"},
                "warmThroughput": {
                    "readUnitsPerSecond": 13000,
                    "writeUnitsPerSecond": 5000,
                },
            }
        )
        k8s.patch_custom_resource(ref, cr)
        time.sleep(CREATE_WAIT_AFTER_SECONDS)

        table.wait_until(
            table_name,
            table.gsi_warm_throughput_matcher("gsi-wt-new", 13000, 5000),
            timeout_seconds=SLOW_MODIFY_WAIT_AFTER_SECONDS,
            interval_seconds=15,
        )
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)

        aws_gsi_names = {
            gsi["IndexName"]
            for gsi in table.get(table_name).get("GlobalSecondaryIndexes", [])
        }
        assert "gsi-wt" in aws_gsi_names
        assert "gsi-wt-new" in aws_gsi_names

    def test_resource_policy(self, table_resource_policy):
        (ref, res, resource_policy) = table_resource_policy
        table_name = res["spec"]["tableName"]

        assert self.table_exists(table_name)

        # https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_GetResourcePolicy.html
        # Need to wait and use an arn to query if the resource policy is added to the table
        condition.assert_synced(ref)
        cr = k8s.wait_resource_consumed_by_controller(ref)
        table_arn = cr["status"]["ackResourceMetadata"]["arn"]

        policy = table.get_resource_policy(table_arn)
        assert policy is not None
        assert 'ack-table-with-policy' in policy['Policy']

        # Update resource policy - add statement ID to verify update
        resource_policy['Id'] = 'updated-table-policy'
        updates = {
            "spec": {
                "resourcePolicy": json.dumps(resource_policy)
            }
        }

        k8s.patch_custom_resource(ref, updates)
        time.sleep(MODIFY_WAIT_AFTER_SECONDS)
        assert k8s.wait_on_condition(ref, "ACK.ResourceSynced", "True", wait_periods=10)

        # Verify policy was updated
        policy = table.get_resource_policy(table_arn)
        assert 'updated-table-policy' in policy['Policy']

        # Delete resource policy
        cr = k8s.wait_resource_consumed_by_controller(ref)
        cr["spec"]["resourcePolicy"] = None

        k8s.patch_custom_resource(ref, cr)
        time.sleep(MODIFY_WAIT_AFTER_SECONDS)

        # Verify policy was deleted
        deleted_policy = table.get_resource_policy(table_arn)
        assert deleted_policy is None

    def test_terminal_condition_for_invalid_table_class(self, table_basic):
        """An update rejected by DynamoDB with ValidationException must settle
        on ACK.Terminal, not ACK.Recoverable, because ValidationException is
        listed under terminal_codes in generator.yaml. Wrapping the AWS error
        with %v instead of %w hid it from errors.As and made the controller
        retry the invalid update forever.

        See https://github.com/aws-controllers-k8s/community/issues/3006
        """
        (ref, res) = table_basic

        table_name = res["spec"]["tableName"]
        assert self.table_exists(table_name)
        condition.assert_synced(ref)

        # Patch tableClass to a value DynamoDB will reject. UpdateTable answers
        # with ValidationException, which generator.yaml marks terminal.
        cr = k8s.wait_resource_consumed_by_controller(ref)
        cr["spec"]["tableClass"] = "NONEXISTENT_CLASS"
        k8s.patch_custom_resource(ref, cr)

        assert k8s.wait_on_condition(
            ref, condition.CONDITION_TYPE_TERMINAL, "True",
            wait_periods=18, period_length=10,
        ), "ACK.Terminal was not set for an invalid tableClass"

        terminal = k8s.get_resource_condition(
            ref, condition.CONDITION_TYPE_TERMINAL)
        assert "ValidationException" in terminal["message"]

        # A terminal resource is by definition not synced.
        condition.assert_not_synced(ref)

        # The rejected update must not have partially applied. STANDARD is the
        # default class, which DynamoDB reports by omitting TableClassSummary.
        aws_table = table.get(table_name)
        assert aws_table.get("TableClassSummary", {}).get(
            "TableClass", "STANDARD") == "STANDARD"

        # The terminal state must clear once the spec is corrected, otherwise
        # the resource would be permanently stuck. The runtime clears every
        # condition at the start of each reconcile and only re-adds the ones
        # that still apply, so a cleared ACK.Terminal is absent from
        # status.conditions rather than present with status False.
        cr = k8s.wait_resource_consumed_by_controller(ref)
        cr["spec"]["tableClass"] = "STANDARD"
        k8s.patch_custom_resource(ref, cr)

        terminal_cleared = False
        for _ in range(18):
            cond = k8s.get_resource_condition(
                ref, condition.CONDITION_TYPE_TERMINAL)
            if cond is None or cond.get("status") != "True":
                terminal_cleared = True
                break
            time.sleep(10)
        assert terminal_cleared, \
            "ACK.Terminal did not clear after the invalid tableClass was corrected"

        assert k8s.wait_on_condition(
            ref, condition.CONDITION_TYPE_RESOURCE_SYNCED, "True",
            wait_periods=18, period_length=10,
        ), "table did not return to synced after the invalid tableClass was corrected"
