#!/usr/bin/env python3
"""Golden cases: one message per API and direction, for every version Grada
supports. Prints `name <TAB> MessageName <TAB> version <TAB> json` lines for
Golden.java, which appends the bytes the Java client writes. The same data is
built on the Elixir side in test/protocol_golden_test.exs.

Fields a version does not have are ignored by the Java converters, so one
JSON serves every version; `since(v, n, value, default)` gives a field its
value only from version n on, where Java would reject it before.
"""
import base64
import json

ZERO_UUID = "AAAAAAAAAAAAAAAAAAAAAA"
# A record batch is opaque to these messages
RECORDS = base64.b64encode(bytes(range(1, 40))).decode()
ASSIGNMENT = base64.b64encode(b"\x00\x01\x02").decode()


# A field left out of the JSON (nested structures of later versions, which
# the converters cannot read for earlier ones)
OMIT = object()


def since(v, n, value, default=None):
    return value if v >= n else default


def omit(data):
    if isinstance(data, dict):
        return {k: omit(x) for k, x in data.items() if x is not OMIT}
    if isinstance(data, list):
        return [omit(x) for x in data]
    return data


REQUESTS = {
    "metadata": ("MetadataRequest", range(0, 13), lambda v: {
        "topics": [{"name": "t", "topicId": ZERO_UUID}],
        "allowAutoTopicCreation": True,
        "includeClusterAuthorizedOperations": False,
        "includeTopicAuthorizedOperations": False}),
    "metadata_all": ("MetadataRequest", range(0, 13), lambda v: {
        "topics": [] if v == 0 else None,
        "allowAutoTopicCreation": True,
        "includeClusterAuthorizedOperations": False,
        "includeTopicAuthorizedOperations": False}),
    "produce": ("ProduceRequest", range(3, 12), lambda v: {
        "transactionalId": None, "acks": -1, "timeoutMs": 1000,
        "topicData": [{"name": "t", "partitionData": [{"index": 3, "records": RECORDS}]}]}),
    "fetch": ("FetchRequest", range(4, 13), lambda v: {
        "clusterId": None, "replicaId": -1, "maxWaitMs": 100, "minBytes": 1, "maxBytes": 1048576,
        "isolationLevel": 1, "sessionId": 0, "sessionEpoch": -1,
        "topics": [{"topic": "t", "topicId": ZERO_UUID, "partitions": [{
            "partition": 3, "currentLeaderEpoch": 7, "fetchOffset": 42, "lastFetchedEpoch": -1,
            "logStartOffset": -1, "partitionMaxBytes": 512}]}],
        "forgottenTopicsData": [], "rackId": ""}),
    "list_offsets": ("ListOffsetsRequest", range(1, 8), lambda v: {
        "replicaId": -1, "isolationLevel": since(v, 2, 1, 0),
        "topics": [{"name": "t", "partitions": [{
            "partitionIndex": 2, "currentLeaderEpoch": 5, "timestamp": -2, "maxNumOffsets": 1}]}]}),
    "offset_commit": ("OffsetCommitRequest", range(2, 9), lambda v: {
        "groupId": "g", "generationId": 7, "generationIdOrMemberEpoch": 7, "memberId": "m-1",
        "groupInstanceId": since(v, 7, "i-1"), "retentionTimeMs": -1,
        "topics": [{"name": "t", "partitions": [{
            "partitionIndex": 2, "committedOffset": 42, "committedLeaderEpoch": -1,
            "commitTimestamp": -1, "committedMetadata": "x"}]}]}),
    "offset_fetch": ("OffsetFetchRequest", range(1, 8), lambda v: {
        "groupId": "g", "topics": [{"name": "t", "partitionIndexes": [0, 3]}],
        "groups": [], "requireStable": False}),
    "find_coordinator": ("FindCoordinatorRequest", range(0, 5), lambda v: {
        "key": since(v, 0, "g") if v < 4 else "", "keyType": 0,
        "coordinatorKeys": ["g"] if v >= 4 else []}),
    "join_group": ("JoinGroupRequest", range(0, 10), lambda v: {
        "groupId": "g", "sessionTimeoutMs": 30000, "rebalanceTimeoutMs": 60000, "memberId": "m-1",
        "groupInstanceId": since(v, 5, "i-1"), "protocolType": "consumer",
        "protocols": [{"name": "range", "metadata": ASSIGNMENT}],
        "reason": since(v, 8, "rejoin")}),
    "sync_group": ("SyncGroupRequest", range(0, 6), lambda v: {
        "groupId": "g", "generationId": 7, "memberId": "m-1", "groupInstanceId": since(v, 3, "i-1"),
        "protocolType": since(v, 5, "consumer"), "protocolName": since(v, 5, "range"),
        "assignments": [{"memberId": "m-1", "assignment": ASSIGNMENT}]}),
    "heartbeat": ("HeartbeatRequest", range(0, 5), lambda v: {
        "groupId": "g", "generationId": 7, "memberId": "m-1",
        "groupInstanceId": since(v, 3, "i-1")}),
    "leave_group": ("LeaveGroupRequest", range(0, 6), lambda v: {
        "groupId": "g", "memberId": "m-1" if v < 3 else "",
        "members": [{"memberId": "m-1", "groupInstanceId": "i-1",
                     "reason": since(v, 5, "bye")}] if v >= 3 else []}),
    "list_groups": ("ListGroupsRequest", range(0, 5), lambda v: {
        "statesFilter": [], "typesFilter": []}),
    "describe_groups": ("DescribeGroupsRequest", range(0, 7), lambda v: {
        "groups": ["g"], "includeAuthorizedOperations": False}),
    "list_groups_states": ("ListGroupsRequest", range(4, 5), lambda v: {
        "statesFilter": ["Stable", "Empty"], "typesFilter": []}),
    "leave_group_members": ("LeaveGroupRequest", range(3, 6), lambda v: {
        "groupId": "g", "members": [{"memberId": "m-1", "groupInstanceId": None, "reason": None},
                                    {"memberId": "", "groupInstanceId": "i-2", "reason": None}]}),
    "offset_delete": ("OffsetDeleteRequest", range(0, 1), lambda v: {
        "groupId": "g", "topics": [{"name": "t", "partitions": [{"partitionIndex": 0},
                                                               {"partitionIndex": 2}]}]}),
    "describe_acls": ("DescribeAclsRequest", range(1, 4), lambda v: {
        "resourceTypeFilter": 2, "resourceNameFilter": "t", "patternTypeFilter": 3,
        "principalFilter": None, "hostFilter": None, "operation": 3, "permissionType": 3}),
    "create_acls": ("CreateAclsRequest", range(1, 4), lambda v: {
        "creations": [{"resourceType": 2, "resourceName": "t", "resourcePatternType": 3,
                       "principal": "User:a", "host": "*", "operation": 3, "permissionType": 3},
                      {"resourceType": 3, "resourceName": "g", "resourcePatternType": 4,
                       "principal": "User:b", "host": "h", "operation": 8, "permissionType": 2}]}),
    "delete_acls": ("DeleteAclsRequest", range(1, 4), lambda v: {
        "filters": [{"resourceTypeFilter": 2, "resourceNameFilter": None, "patternTypeFilter": 1,
                     "principalFilter": "User:a", "hostFilter": None, "operation": 1,
                     "permissionType": 1}]}),
    "describe_log_dirs": ("DescribeLogDirsRequest", range(1, 5), lambda v: {
        "topics": [{"topic": "t", "partitions": [0, 1]}]}),
    "describe_log_dirs_all": ("DescribeLogDirsRequest", range(1, 5), lambda v: {"topics": None}),
    "elect_leaders": ("ElectLeadersRequest", range(1, 3), lambda v: {
        "electionType": 0, "topicPartitions": [{"topic": "t", "partitions": [0, 1]}],
        "timeoutMs": 60000}),
    "elect_leaders_all": ("ElectLeadersRequest", range(1, 3), lambda v: {
        "electionType": 1, "topicPartitions": None, "timeoutMs": 60000}),
    "alter_partition_reassignments": ("AlterPartitionReassignmentsRequest", range(0, 1), lambda v: {
        "timeoutMs": 60000, "topics": [{"name": "t", "partitions": [
            {"partitionIndex": 0, "replicas": [1, 2]}, {"partitionIndex": 1, "replicas": None}]}]}),
    "list_partition_reassignments": ("ListPartitionReassignmentsRequest", range(0, 1), lambda v: {
        "timeoutMs": 60000, "topics": [{"name": "t", "partitionIndexes": [0, 1]}]}),
    "list_partition_reassignments_all": ("ListPartitionReassignmentsRequest", range(0, 1), lambda v: {
        "timeoutMs": 60000, "topics": None}),
    "describe_client_quotas": ("DescribeClientQuotasRequest", range(0, 2), lambda v: {
        "components": [{"entityType": "user", "matchType": 0, "match": "a"},
                       {"entityType": "client-id", "matchType": 2, "match": None}],
        "strict": False}),
    "alter_client_quotas": ("AlterClientQuotasRequest", range(0, 2), lambda v: {
        "entries": [{"entity": [{"entityType": "user", "entityName": "a"},
                                {"entityType": "client-id", "entityName": None}],
                     "ops": [{"key": "producer_byte_rate", "value": 1024.0, "remove": False},
                             {"key": "consumer_byte_rate", "value": 0.0, "remove": True}]}],
        "validateOnly": False}),
    "init_producer_id": ("InitProducerIdRequest", range(0, 5), lambda v: {
        "transactionalId": None, "transactionTimeoutMs": -1,
        "producerId": since(v, 3, 9, -1), "producerEpoch": since(v, 3, 2, -1)}),
    "create_topics": ("CreateTopicsRequest", range(2, 8), lambda v: {
        "topics": [{"name": "t", "numPartitions": 3, "replicationFactor": 2, "assignments": [],
                    "configs": [{"name": "cleanup.policy", "value": "compact"}]}],
        "timeoutMs": 5000, "validateOnly": False}),
    "delete_topics": ("DeleteTopicsRequest", range(1, 7), lambda v: {
        "topicNames": ["t"] if v < 6 else [],
        "topics": [{"name": "t", "topicId": ZERO_UUID}] if v >= 6 else [],
        "timeoutMs": 5000}),
    "describe_configs": ("DescribeConfigsRequest", range(1, 5), lambda v: {
        "resources": [{"resourceType": 2, "resourceName": "t", "configurationKeys": ["retention.ms"]},
                      {"resourceType": 4, "resourceName": "1", "configurationKeys": None}],
        "includeSynonyms": False, "includeDocumentation": False}),
    "incremental_alter_configs": ("IncrementalAlterConfigsRequest", range(0, 2), lambda v: {
        "resources": [{"resourceType": 2, "resourceName": "t", "configs": [
            {"name": "retention.ms", "configOperation": 0, "value": "1000"},
            {"name": "cleanup.policy", "configOperation": 1, "value": None}]}],
        "validateOnly": False}),
    "create_partitions": ("CreatePartitionsRequest", range(0, 4), lambda v: {
        "topics": [{"name": "t", "count": 6, "assignments": None}], "timeoutMs": 30000,
        "validateOnly": False}),
    "delete_records": ("DeleteRecordsRequest", range(0, 3), lambda v: {
        "topics": [{"name": "t", "partitions": [{"partitionIndex": 0, "offset": 42},
                                                {"partitionIndex": 2, "offset": -1}]}],
        "timeoutMs": 30000}),
    "delete_groups": ("DeleteGroupsRequest", range(0, 3), lambda v: {"groupsNames": ["g1", "g2"]}),
    "offset_fetch_all": ("OffsetFetchRequest", range(2, 8), lambda v: {
        "groupId": "g", "topics": None, "groups": [], "requireStable": False}),
    # the consumer group protocol (JoinGroup / SyncGroup metadata), without
    # its version prefix
    "consumer_subscription": ("ConsumerProtocolSubscription", range(0, 4), lambda v: {
        "topics": ["t1", "t2"], "userData": "",
        "ownedPartitions": since(v, 1, [{"topic": "t1", "partitions": [0, 2]}], []),
        "generationId": since(v, 2, 7, -1), "rackId": since(v, 3, "r1")}),
    "consumer_assignment": ("ConsumerProtocolAssignment", range(0, 4), lambda v: {
        "assignedPartitions": [{"topic": "t1", "partitions": [0, 1]}], "userData": ""}),
    "sasl_handshake": ("SaslHandshakeRequest", range(0, 2), lambda v: {"mechanism": "SCRAM-SHA-256"}),
    "sasl_authenticate": ("SaslAuthenticateRequest", range(0, 3), lambda v: {
        "authBytes": base64.b64encode(b"n,,n=alice,r=abc").decode()}),
}

LEADER = {"leaderId": 2, "leaderEpoch": 5}

RESPONSES = {
    "metadata": ("MetadataResponse", range(0, 13), lambda v: {
        "throttleTimeMs": 0,
        "brokers": [{"nodeId": 1, "host": "h1", "port": 9092, "rack": since(v, 1, "r1")},
                    {"nodeId": 2, "host": "h2", "port": 9093, "rack": None}],
        "clusterId": since(v, 2, "c"), "controllerId": 1,
        "topics": [
            {"errorCode": 0, "name": "t", "topicId": ZERO_UUID, "isInternal": False,
             "partitions": [
                 {"errorCode": 0, "partitionIndex": 0, "leaderId": 1, "leaderEpoch": since(v, 7, 4, -1),
                  "replicaNodes": [1, 2], "isrNodes": [1], "offlineReplicas": since(v, 5, [2], [])},
                 {"errorCode": 5, "partitionIndex": 1, "leaderId": -1, "leaderEpoch": -1,
                  "replicaNodes": [2], "isrNodes": [], "offlineReplicas": []}],
             "topicAuthorizedOperations": -2147483648},
            {"errorCode": 3, "name": "u", "topicId": ZERO_UUID, "isInternal": False,
             "partitions": [], "topicAuthorizedOperations": -2147483648}],
        "clusterAuthorizedOperations": -2147483648}),
    "produce": ("ProduceResponse", range(3, 12), lambda v: {
        "responses": [{"name": "t", "partitionResponses": [
            {"index": 3, "errorCode": 0, "baseOffset": 77, "logAppendTimeMs": -1, "logStartOffset": 0,
             "recordErrors": [], "errorMessage": None},
            {"index": 4, "errorCode": 6, "baseOffset": -1, "logAppendTimeMs": -1, "logStartOffset": -1,
             "recordErrors": since(v, 8, [{"batchIndex": 0, "batchIndexErrorMessage": "bad"}], []),
             "errorMessage": since(v, 8, "not leader"),
             "currentLeader": since(v, 10, LEADER, OMIT)}]}],
        "throttleTimeMs": 0, "nodeEndpoints": []}),
    "fetch": ("FetchResponse", range(4, 13), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "sessionId": 0,
        "responses": [{"topic": "t", "topicId": ZERO_UUID, "partitions": [
            {"partitionIndex": 0, "errorCode": 0, "highWatermark": 10, "lastStableOffset": 10,
             "logStartOffset": 0, "abortedTransactions": [{"producerId": 5, "firstOffset": 8},
                                                          {"producerId": 6, "firstOffset": 2}],
             "preferredReadReplica": -1, "records": RECORDS,
             "currentLeader": since(v, 12, LEADER, OMIT)},
            {"partitionIndex": 1, "errorCode": 74, "highWatermark": -1, "lastStableOffset": -1,
             "logStartOffset": -1, "abortedTransactions": None, "preferredReadReplica": -1,
             "records": None}]}],
        "nodeEndpoints": []}),
    "list_offsets": ("ListOffsetsResponse", range(1, 8), lambda v: {
        "throttleTimeMs": 0, "topics": [{"name": "t", "partitions": [
            {"partitionIndex": 2, "errorCode": 0, "timestamp": -1, "offset": 42,
             "leaderEpoch": since(v, 4, 5, -1)},
            {"partitionIndex": 3, "errorCode": 74, "timestamp": -1, "offset": -1, "leaderEpoch": -1}]}]}),
    "offset_commit": ("OffsetCommitResponse", range(2, 9), lambda v: {
        "throttleTimeMs": 0, "topics": [{"name": "t", "partitions": [
            {"partitionIndex": 2, "errorCode": 0}, {"partitionIndex": 3, "errorCode": 22}]}]}),
    "offset_fetch": ("OffsetFetchResponse", range(1, 8), lambda v: {
        "throttleTimeMs": 0, "topics": [{"name": "t", "partitions": [
            {"partitionIndex": 0, "committedOffset": 42, "committedLeaderEpoch": -1,
             "metadata": "x", "errorCode": 0},
            {"partitionIndex": 3, "committedOffset": -1, "committedLeaderEpoch": -1,
             "metadata": None, "errorCode": 0}]}],
        "errorCode": 0, "groups": []}),
    "find_coordinator": ("FindCoordinatorResponse", range(0, 5), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "errorMessage": None, "nodeId": 2 if v < 4 else 0,
        "host": "h2" if v < 4 else "", "port": 9093 if v < 4 else 0,
        "coordinators": [{"key": "g", "nodeId": 2, "host": "h2", "port": 9093, "errorCode": 0,
                          "errorMessage": None}] if v >= 4 else []}),
    "join_group": ("JoinGroupResponse", range(0, 10), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "generationId": 7,
        "protocolType": since(v, 7, "consumer"), "protocolName": "range", "leader": "m-1",
        "skipAssignment": False, "memberId": "m-2",
        "members": [{"memberId": "m-1", "groupInstanceId": since(v, 5, "i-1"), "metadata": ASSIGNMENT},
                    {"memberId": "m-2", "groupInstanceId": None, "metadata": ASSIGNMENT}]}),
    "heartbeat": ("HeartbeatResponse", range(0, 5), lambda v: {
        "throttleTimeMs": 0, "errorCode": 27}),
    "leave_group": ("LeaveGroupResponse", range(0, 6), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0,
        "members": [{"memberId": "m-1", "groupInstanceId": "i-1", "errorCode": 25}] if v >= 3 else []}),
    "sync_group": ("SyncGroupResponse", range(0, 6), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "protocolType": since(v, 5, "consumer"),
        "protocolName": since(v, 5, "range"),
        # ConsumerProtocolAssignment v0: topic "t" partitions [0, 1], no user data
        "assignment": base64.b64encode(
            b"\x00\x00" + b"\x00\x00\x00\x01" + b"\x00\x01t" + b"\x00\x00\x00\x02"
            + b"\x00\x00\x00\x00\x00\x00\x00\x01" + b"\xff\xff\xff\xff").decode()}),
    "describe_groups": ("DescribeGroupsResponse", range(0, 7), lambda v: {
        "throttleTimeMs": 0, "groups": [{
            "errorCode": 0, "errorMessage": None, "groupId": "g", "groupState": "Stable", "protocolType": "consumer",
            "protocolData": "range", "members": [{
                "memberId": "m-1", "groupInstanceId": since(v, 4, "i-1"), "clientId": "c",
                "clientHost": "/h", "memberMetadata": ASSIGNMENT, "memberAssignment": ASSIGNMENT}],
            "authorizedOperations": -2147483648}]}),
    "list_groups": ("ListGroupsResponse", range(0, 5), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0,
        "groups": [{"groupId": "g", "protocolType": "consumer", "groupState": "Stable"}]}),
    "init_producer_id": ("InitProducerIdResponse", range(0, 5), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "producerId": 9, "producerEpoch": 2}),
    "create_topics": ("CreateTopicsResponse", range(2, 8), lambda v: {
        "throttleTimeMs": 0, "topics": [
            {"name": "t", "topicId": ZERO_UUID, "errorCode": 0, "errorMessage": None,
             "topicConfigErrorCode": 0, "numPartitions": 3, "replicationFactor": 2,
             "configs": since(v, 5, [{"name": "cleanup.policy", "value": "compact", "readOnly": False,
                                      "configSource": 1, "isSensitive": False}], OMIT)},
            {"name": "u", "topicId": ZERO_UUID, "errorCode": 36, "errorMessage": "exists",
             "topicConfigErrorCode": since(v, 5, 40, 0), "numPartitions": -1,
             "replicationFactor": -1, "configs": since(v, 5, None, OMIT)}]}),
    "delete_topics": ("DeleteTopicsResponse", range(1, 7), lambda v: {
        "throttleTimeMs": 0, "responses": [
            {"name": "t", "topicId": ZERO_UUID, "errorCode": 0, "errorMessage": None},
            {"name": "u", "topicId": ZERO_UUID, "errorCode": 3, "errorMessage": since(v, 5, "unknown")}]}),
    "describe_configs": ("DescribeConfigsResponse", range(1, 5), lambda v: {
        "throttleTimeMs": 0, "results": [
            {"errorCode": 0, "errorMessage": None, "resourceType": 2, "resourceName": "t", "configs": [
                {"name": "retention.ms", "value": "1000", "readOnly": False, "configSource": 1,
                 "isSensitive": False, "synonyms": [{"name": "log.retention.ms", "value": "1000", "source": 1}],
                 "configType": 5, "documentation": "doc"},
                {"name": "secret", "value": None, "readOnly": True, "configSource": 4,
                 "isSensitive": True, "synonyms": [], "configType": 0, "documentation": None}]},
            {"errorCode": 3, "errorMessage": "unknown", "resourceType": 2, "resourceName": "u", "configs": []}]}),
    "incremental_alter_configs": ("IncrementalAlterConfigsResponse", range(0, 2), lambda v: {
        "throttleTimeMs": 0, "responses": [
            {"errorCode": 0, "errorMessage": None, "resourceType": 2, "resourceName": "t"},
            {"errorCode": 40, "errorMessage": "bad value", "resourceType": 2, "resourceName": "u"}]}),
    "create_partitions": ("CreatePartitionsResponse", range(0, 4), lambda v: {
        "throttleTimeMs": 0, "results": [{"name": "t", "errorCode": 0, "errorMessage": None},
                                         {"name": "u", "errorCode": 37, "errorMessage": "fewer"}]}),
    "delete_records": ("DeleteRecordsResponse", range(0, 3), lambda v: {
        "throttleTimeMs": 0, "topics": [{"name": "t", "partitions": [
            {"partitionIndex": 0, "lowWatermark": 42, "errorCode": 0},
            {"partitionIndex": 2, "lowWatermark": -1, "errorCode": 6}]}]}),
    "delete_groups": ("DeleteGroupsResponse", range(0, 3), lambda v: {
        "throttleTimeMs": 0, "results": [{"groupId": "g1", "errorCode": 0}, {"groupId": "g2", "errorCode": 68}]}),
    "offset_delete": ("OffsetDeleteResponse", range(0, 1), lambda v: {
        "errorCode": 0, "throttleTimeMs": 0, "topics": [{"name": "t", "partitions": [
            {"partitionIndex": 0, "errorCode": 0}, {"partitionIndex": 2, "errorCode": 86}]}]}),
    "describe_acls": ("DescribeAclsResponse", range(1, 4), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "errorMessage": None, "resources": [{
            "resourceType": 2, "resourceName": "t", "patternType": 3, "acls": [
                {"principal": "User:a", "host": "*", "operation": 3, "permissionType": 3},
                {"principal": "User:b", "host": "h", "operation": 4, "permissionType": 2}]}]}),
    "describe_acls_error": ("DescribeAclsResponse", range(1, 4), lambda v: {
        "throttleTimeMs": 0, "errorCode": 54, "errorMessage": "No Authorizer", "resources": []}),
    "create_acls": ("CreateAclsResponse", range(1, 4), lambda v: {
        "throttleTimeMs": 0, "results": [{"errorCode": 0, "errorMessage": None},
                                         {"errorCode": 54, "errorMessage": "no"}]}),
    "delete_acls": ("DeleteAclsResponse", range(1, 4), lambda v: {
        "throttleTimeMs": 0, "filterResults": [
            {"errorCode": 0, "errorMessage": None, "matchingAcls": [
                {"errorCode": 0, "errorMessage": None, "resourceType": 2, "resourceName": "t",
                 "patternType": 3, "principal": "User:a", "host": "*", "operation": 3,
                 "permissionType": 3}]},
            {"errorCode": 54, "errorMessage": "no", "matchingAcls": []}]}),
    "describe_log_dirs": ("DescribeLogDirsResponse", range(1, 5), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "results": [{
            "errorCode": 0, "logDir": "/d", "topics": [{"name": "t", "partitions": [
                {"partitionIndex": 0, "partitionSize": 100, "offsetLag": 0, "isFutureKey": False},
                {"partitionIndex": 1, "partitionSize": 7, "offsetLag": 3, "isFutureKey": True}]}],
            "totalBytes": since(v, 4, 1000, -1), "usableBytes": since(v, 4, 500, -1)}]}),
    "elect_leaders": ("ElectLeadersResponse", range(1, 3), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "replicaElectionResults": [{"topic": "t", "partitionResult": [
            {"partitionId": 0, "errorCode": 0, "errorMessage": None},
            {"partitionId": 1, "errorCode": 84, "errorMessage": "not needed"}]}]}),
    "alter_partition_reassignments": ("AlterPartitionReassignmentsResponse", range(0, 1), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "errorMessage": None, "responses": [{"name": "t", "partitions": [
            {"partitionIndex": 0, "errorCode": 0, "errorMessage": None},
            {"partitionIndex": 1, "errorCode": 85, "errorMessage": "none"}]}]}),
    "list_partition_reassignments": ("ListPartitionReassignmentsResponse", range(0, 1), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "errorMessage": None, "topics": [{"name": "t", "partitions": [
            {"partitionIndex": 0, "replicas": [1, 2, 3], "addingReplicas": [3],
             "removingReplicas": [1]}]}]}),
    "describe_client_quotas": ("DescribeClientQuotasResponse", range(0, 2), lambda v: {
        "throttleTimeMs": 0, "errorCode": 0, "errorMessage": None, "entries": [{
            "entity": [{"entityType": "user", "entityName": "a"},
                       {"entityType": "client-id", "entityName": None}],
            "values": [{"key": "producer_byte_rate", "value": 1024.0}]}]}),
    "alter_client_quotas": ("AlterClientQuotasResponse", range(0, 2), lambda v: {
        "throttleTimeMs": 0, "entries": [
            {"errorCode": 0, "errorMessage": None, "entity": [{"entityType": "user", "entityName": "a"}]},
            {"errorCode": 42, "errorMessage": "bad", "entity": [{"entityType": "client-id",
                                                                "entityName": None}]}]}),
    "sasl_handshake": ("SaslHandshakeResponse", range(0, 2), lambda v: {
        "errorCode": 0, "mechanisms": ["PLAIN", "SCRAM-SHA-256"]}),
    "sasl_authenticate": ("SaslAuthenticateResponse", range(0, 3), lambda v: {
        "errorCode": 0, "errorMessage": None,
        "authBytes": base64.b64encode(b"r=abcdef,s=c2FsdA==,i=4096").decode(),
        "sessionLifetimeMs": since(v, 1, 3600000, 0)}),
    "sasl_authenticate_error": ("SaslAuthenticateResponse", range(0, 3), lambda v: {
        "errorCode": 58, "errorMessage": "Authentication failed", "authBytes": "",
        "sessionLifetimeMs": 0}),
}

for kind, cases in (("req", REQUESTS), ("resp", RESPONSES)):
    for name, (message, versions, data) in cases.items():
        for v in versions:
            print(f"{kind}:{name}\t{message}\t{v}\t{json.dumps(omit(data(v)), separators=(',', ':'))}")
