//! Sample requests, responses and pushes: one of every shape the codec has.
//!
//! The round-trip tests run over these, and the `vectors` example writes
//! them as golden bytes for the client SDKs in `sdk/conformance`. Compiled
//! for tests and behind the `samples` feature only; nothing in the broker
//! uses it.

use bytes::Bytes;

use crate::*;

/// One request of every shape, including the nullable and empty cases.
pub fn requests() -> Vec<Request> {
    vec![
        Request::ApiVersions,
        Request::Metadata(MetadataRequest { names: vec![] }),
        Request::Metadata(MetadataRequest { names: vec!["orders".into(), "päckchen".into()] }),
        Request::Produce(ProduceRequest {
            tenant: DEFAULT_TENANT.into(),
            txn_id: None,
            timeout_ms: 5_000,
            resources: vec![ProduceResource {
                resource_id: 7,
                partitions: vec![
                    ProducePartition { partition: 0, batch: Bytes::from_static(b"batch-0") },
                    ProducePartition { partition: 3, batch: Bytes::new() },
                ],
            }],
        }),
        Request::Produce(ProduceRequest {
            tenant: DEFAULT_TENANT.into(),
            txn_id: Some("txn-1".into()),
            timeout_ms: 0,
            resources: vec![],
        }),
        Request::FindCoordinator(FindCoordinatorRequest { key_type: coordinator::PRODUCER, key: String::new() }),
        Request::InitProducer(InitProducerRequest {
            tenant: DEFAULT_TENANT.into(),
            txn_id: None,
            txn_timeout_ms: 60_000,
        }),
        Request::InitProducer(InitProducerRequest {
            tenant: DEFAULT_TENANT.into(),
            txn_id: Some("payments".into()),
            txn_timeout_ms: 0,
        }),
        Request::AddPartitionsToTxn(AddPartitionsToTxnRequest {
            tenant: DEFAULT_TENANT.into(),
            txn_id: "payments".into(),
            producer_id: 17,
            producer_epoch: 2,
            resources: vec![TxnResource { resource_id: 7, partitions: vec![0, 1] }],
        }),
        Request::EndTxn(EndTxnRequest {
            tenant: DEFAULT_TENANT.into(),
            txn_id: "payments".into(),
            producer_id: 17,
            producer_epoch: 2,
            commit: true,
        }),
        Request::Subscribe(SubscribeRequest {
            queue_id: 9,
            consumer_tag: "worker-1".into(),
            credit_msgs: 100,
            credit_bytes: 1 << 20,
            exclusive: false,
            notify_active: false,
            resume: None,
            held: None,
        }),
        Request::Subscribe(SubscribeRequest {
            queue_id: 9,
            consumer_tag: "worker-2".into(),
            credit_msgs: 10,
            credit_bytes: 1 << 20,
            exclusive: false,
            notify_active: true,
            resume: None,
            held: None,
        }),
        Request::Credit(CreditRequest { subscription_id: 3, add_msgs: 10, add_bytes: 4096 }),
        Request::Ack(AckRequest::plain(9, vec![(0, 3), (5, 6)])),
        Request::Ack(AckRequest {
            queue_id: 9,
            txn_id: Some("payments".into()),
            tenant: "acme".into(),
            producer: Some((4000, 3)),
            ranges: vec![(7, 9)],
        }),
        Request::Nack(NackRequest {
            queue_id: 9,
            ranges: vec![(4, 5)],
            requeue: true,
            delay_ms: 0,
            subscription_id: None,
        }),
        Request::Nack(NackRequest {
            queue_id: 9,
            ranges: vec![(4, 6)],
            requeue: true,
            delay_ms: 250,
            subscription_id: Some(3),
        }),
        Request::Unsubscribe(UnsubscribeRequest { subscription_id: 3 }),
        Request::CreateStream(CreateStreamRequest {
            name: "orders".into(),
            tenant: "shop".into(),
            partitions: 6,
            replication: 3,
            configs: vec![("retention.ms".into(), "1000".into())],
        }),
        Request::CreateQueue(CreateQueueRequest {
            name: "jobs".into(),
            tenant: "default".into(),
            priority_levels: 1,
            single_active: false,
            dlq: None,
            replication: 3,
            configs: vec![],
        }),
        Request::DeclareExchange(DeclareExchangeRequest {
            name: "events".into(),
            tenant: String::new(),
            exchange_type: exchange_type::TOPIC,
            configs: vec![],
        }),
        Request::Bind(BindRequest {
            exchange_id: 4,
            queue_id: 5,
            binding_key: "eu.#".into(),
            header_match: vec![(Bytes::from_static(b"k"), None)],
            match_all: true,
        }),
        Request::Unbind(BindRequest {
            exchange_id: 4,
            queue_id: 5,
            binding_key: String::new(),
            header_match: vec![],
            match_all: false,
        }),
        Request::DeleteResource(DeleteResourceRequest { resource_id: 1 << 40, if_empty: true }),
        Request::DescribeConfigs(DescribeConfigsRequest { resource_ids: vec![7, 1 << 40] }),
        Request::DescribeConfigs(DescribeConfigsRequest { resource_ids: vec![] }),
        Request::AlterConfigs(AlterConfigsRequest {
            resource_id: 1 << 40,
            set: vec![("ack.timeout.ms".into(), "5000".into())],
            delete: vec![String::new(), "x".into()],
        }),
        Request::GroupHeartbeat(GroupHeartbeatRequest {
            tenant: DEFAULT_TENANT.into(),
            group_id: "billing".into(),
            member_id: String::new(),
            member_epoch: 0,
            rebalance_timeout_ms: 30_000,
            subscribed: Some(vec![7, 8]),
            owned: None,
            instance_id: None,
            subscribed_pattern: None,
        }),
        Request::GroupHeartbeat(GroupHeartbeatRequest {
            tenant: DEFAULT_TENANT.into(),
            group_id: "billing".into(),
            member_id: "m1.2".into(),
            member_epoch: -1,
            rebalance_timeout_ms: 30_000,
            subscribed: None,
            owned: Some(vec![TxnResource { resource_id: 7, partitions: vec![0, 2] }]),
            instance_id: None,
            subscribed_pattern: None,
        }),
        Request::CommitOffsets(CommitOffsetsRequest {
            tenant: DEFAULT_TENANT.into(),
            group_id: "billing".into(),
            member_id: "m1.2".into(),
            member_epoch: 4,
            resources: vec![OffsetCommitResource {
                resource_id: 7,
                partitions: vec![
                    OffsetCommitPartition { partition: 0, offset: 42, leader_term: 3, metadata: Some("m".into()) },
                    OffsetCommitPartition { partition: 1, offset: 0, leader_term: 0, metadata: None },
                ],
            }],
        }),
        Request::OffsetFetch(OffsetFetchRequest {
            tenant: DEFAULT_TENANT.into(),
            group_id: "billing".into(),
            require_stable: true,
            resources: vec![TxnResource { resource_id: 7, partitions: vec![0] }],
        }),
        Request::AddOffsetsToTxn(AddOffsetsToTxnRequest {
            tenant: DEFAULT_TENANT.into(),
            txn_id: "t".into(),
            producer_id: 9,
            producer_epoch: 2,
            group_id: "billing".into(),
            member_id: "m1.2".into(),
            member_epoch: 4,
            resources: vec![OffsetCommitResource {
                resource_id: 7,
                partitions: vec![
                    OffsetCommitPartition { partition: 0, offset: 42, leader_term: 3, metadata: Some("m".into()) },
                    OffsetCommitPartition { partition: 1, offset: 0, leader_term: 0, metadata: None },
                ],
            }],
        }),
        // The SDKs do not add nodes in a zone; `lotse node add` does.
        Request::AddNode(AddNodeRequest {
            node_id: 4,
            peer: "10.0.0.4:7000".into(),
            client: "10.0.0.4:9000".into(),
            zone: None,
        }),
        Request::RemoveNode(RemoveNodeRequest { node_id: 2 }),
        Request::DescribeNodes(DescribeNodesRequest::default()),
        Request::SettleVoters(SettleVotersRequest { group: 1_099_511_627_776, voters: vec![1, 3, 4] }),
        Request::DeadLetter(DeadLetterRequest { queue_id: 1_099_511_627_777, batches: vec![Bytes::from_static(b"x")] }),
        Request::VerifyTxn(VerifyTxnRequest {
            tenant: DEFAULT_TENANT.into(),
            txn_id: "orders-app".into(),
            producer_id: 4_000,
            producer_epoch: 3,
            resource_id: 1_099_511_627_776,
            partition: 2,
            add: false,
        }),
        Request::CheckEmpty(CheckEmptyRequest { resource_id: 1_099_511_627_776, partition: 3 }),
        Request::WriteTxnMarkers(WriteTxnMarkersRequest {
            markers: vec![
                TxnMarker {
                    producer_id: 17,
                    producer_epoch: 3,
                    commit: false,
                    coordinator_epoch: 9,
                    decision: None,
                    resources: vec![TxnResource { resource_id: 7, partitions: vec![1] }],
                },
                TxnMarker {
                    producer_id: 18,
                    producer_epoch: 3,
                    commit: true,
                    coordinator_epoch: 9,
                    decision: Some(1 << 40 | 2),
                    resources: vec![TxnResource { resource_id: 7, partitions: vec![1] }],
                },
            ],
        }),
        Request::Fetch(FetchRequest {
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1 << 20,
            isolation: isolation::COMMITTED,
            resources: vec![FetchResource {
                resource_id: 7,
                partitions: vec![FetchPartition { partition: 1, fetch_offset: 42, leader_term: 3, max_bytes: 4096 }],
            }],
            allow_follower: false,
            zone: None,
        }),
        Request::Fetch(FetchRequest {
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1 << 20,
            isolation: isolation::COMMITTED,
            resources: vec![FetchResource {
                resource_id: 7,
                partitions: vec![FetchPartition { partition: 1, fetch_offset: 42, leader_term: 3, max_bytes: 4096 }],
            }],
            allow_follower: true,
            zone: None,
        }),
        Request::SaslHandshake(SaslHandshakeRequest { mechanism: "SCRAM-SHA-512".into() }),
        Request::SaslAuthenticate(SaslAuthenticateRequest { auth_bytes: Bytes::from_static(b"n,,n=alice,r=x") }),
        Request::SaslAuthenticate(SaslAuthenticateRequest { auth_bytes: Bytes::new() }),
        Request::AlterUser(AlterUserRequest {
            user: "alice".into(),
            credential: Some(ScramCredentialData {
                iterations: 4096,
                salt: Bytes::from_static(b"salt"),
                stored_key: Bytes::from(vec![1u8; 64]),
                server_key: Bytes::from(vec![2u8; 64]),
            }),
            // The SHA-256 credential's tag is left out of the golden vectors
            // (ADR 0157): `lotse-proto`'s tests cover it, and each SDK's
            // tests check it against the bytes `encode_request` writes.
            credential_256: None,
            // Tag 1 too (ADR 0157), which only nodes send.
            mechanisms: None,
        }),
        Request::AlterUser(AlterUserRequest {
            user: "bob".into(),
            credential: None,
            credential_256: None,
            mechanisms: None,
        }),
        Request::DescribeUsers(DescribeUsersRequest::default()),
        Request::CreateTenant(CreateTenantRequest { name: "shop".into() }),
        Request::DeleteTenant(DeleteTenantRequest { name: "shop".into() }),
        Request::DescribeTenants(DescribeTenantsRequest),
        Request::AlterRoleBindings(AlterRoleBindingsRequest {
            add: vec![RoleBindingData {
                subject_kind: subject_kind::GROUP,
                subject: "ops".into(),
                role: role::CONSUMER,
                tenant: "shop".into(),
                prefix: "orders-".into(),
            }],
            remove: vec![RoleBindingData {
                subject_kind: subject_kind::USER,
                subject: "eve".into(),
                role: role::CLUSTER_ADMIN,
                tenant: String::new(),
                prefix: String::new(),
            }],
        }),
        Request::DescribeRoleBindings(DescribeRoleBindingsRequest),
        Request::WhoAmI(WhoAmIRequest),
        Request::DescribeMetrics(DescribeMetricsRequest),
        Request::ListOffsets(ListOffsetsRequest {
            isolation: isolation::COMMITTED,
            resources: vec![ListOffsetsResource {
                resource_id: 7,
                partitions: vec![
                    ListOffsetsPartition { partition: 0, timestamp: list_offsets::EARLIEST },
                    ListOffsetsPartition { partition: 1, timestamp: list_offsets::LATEST },
                    ListOffsetsPartition { partition: 2, timestamp: 1_700_000_000_000 },
                ],
            }],
            allow_follower: false,
        }),
        Request::ListOffsets(ListOffsetsRequest {
            isolation: isolation::COMMITTED,
            resources: vec![ListOffsetsResource {
                resource_id: 7,
                partitions: vec![ListOffsetsPartition { partition: 1, timestamp: list_offsets::LATEST }],
            }],
            allow_follower: true,
        }),
        // Ids in a tenant other than the default one carry it as a tag
        // (ADR 0062).
        Request::InitProducer(InitProducerRequest {
            txn_id: Some("payments".into()),
            tenant: "acme".into(),
            txn_timeout_ms: 60_000,
        }),
        Request::Produce(ProduceRequest {
            txn_id: Some("payments".into()),
            tenant: "acme".into(),
            timeout_ms: 5_000,
            resources: vec![],
        }),
        Request::GroupHeartbeat(GroupHeartbeatRequest {
            tenant: "acme".into(),
            group_id: "billing".into(),
            member_id: String::new(),
            member_epoch: 0,
            rebalance_timeout_ms: 30_000,
            subscribed: Some(vec![7]),
            owned: None,
            instance_id: None,
            subscribed_pattern: None,
        }),
        Request::GroupHeartbeat(GroupHeartbeatRequest {
            tenant: "acme".into(),
            group_id: "billing".into(),
            member_id: String::new(),
            member_epoch: 0,
            rebalance_timeout_ms: 30_000,
            subscribed: Some(vec![7]),
            owned: None,
            instance_id: Some("billing-worker-3".into()),
            subscribed_pattern: None,
        }),
        Request::GroupHeartbeat(GroupHeartbeatRequest {
            tenant: DEFAULT_TENANT.into(),
            group_id: "billing".into(),
            member_id: String::new(),
            member_epoch: 0,
            rebalance_timeout_ms: 30_000,
            subscribed: Some(vec![7]),
            owned: None,
            instance_id: Some("billing-worker-4".into()),
            subscribed_pattern: Some("orders-(eu|us)-.*".into()),
        }),
        Request::AddOffsetsToTxn(AddOffsetsToTxnRequest {
            tenant: "acme".into(),
            txn_id: "payments".into(),
            producer_id: 17,
            producer_epoch: 2,
            group_id: "billing".into(),
            member_id: "m-1".into(),
            member_epoch: 3,
            resources: vec![],
        }),
        Request::PurgeQueue(QueueActionRequest { queue_id: 1_099_511_627_777, up_to: 0 }),
        Request::Requeue(QueueActionRequest { queue_id: 1_099_511_627_778, up_to: 5_000 }),
        Request::MoveLeader(MoveLeaderRequest { resource_id: 1_099_511_627_776, partition: 1, node_id: 3 }),
        Request::MoveLeader(MoveLeaderRequest { resource_id: 1_099_511_627_776, partition: 1, node_id: 0 }),
        Request::ReassignPartition(ReassignPartitionRequest {
            resource_id: 1_099_511_627_776,
            partition: 1,
            voters: vec![2, 4, 5],
        }),
        Request::ReassignPartition(ReassignPartitionRequest {
            resource_id: 1_099_511_627_776,
            partition: 0,
            voters: vec![],
        }),
        Request::CreatePartitions(CreatePartitionsRequest { resource_id: 1_099_511_627_776, count: 12 }),
        Request::DescribeSessions(DescribeSessionsRequest),
        Request::RenewCertificate(RenewCertificateRequest {
            csr: Bytes::from_static(b"0\x81\x9a stands for a PKCS #10 request"),
        }),
        Request::CreateToken(CreateTokenRequest {
            name: "ci".into(),
            owner: "alice".into(),
            lifetime: 2,
            secret_hash: Bytes::from(vec![0xab; 32]),
            kafka: None,
        }),
        Request::DescribeTokens(DescribeTokensRequest { owner: None }),
        Request::DescribeTokens(DescribeTokensRequest { owner: Some("alice".into()) }),
        Request::RevokeToken(RevokeTokenRequest { id: 41 }),
        Request::AlterQuota(AlterQuotaRequest { tenant: "shop".into(), prefix: "".into(), bytes: Some(1 << 30) }),
        Request::AlterQuota(AlterQuotaRequest { tenant: "shop".into(), prefix: "orders.".into(), bytes: None }),
        Request::DescribeQuotas(DescribeQuotasRequest { tenant: None }),
        Request::DescribeQuotas(DescribeQuotasRequest { tenant: Some("shop".into()) }),
        Request::AlterRate(AlterRateRequest {
            tenant: "shop".into(),
            subject: None,
            in_bps: Some(1 << 20),
            out_bps: None,
            directions: None,
        }),
        Request::AlterRate(AlterRateRequest {
            tenant: "shop".into(),
            subject: Some(SubjectRef { group: true, name: "ops".into() }),
            in_bps: Some(1_000),
            out_bps: Some(2_000),
            directions: None,
        }),
        Request::AlterConnectionLimit(AlterConnectionLimitRequest { subject: None, max: Some(100) }),
        Request::AlterConnectionLimit(AlterConnectionLimitRequest {
            subject: Some(SubjectRef { group: false, name: "ada".into() }),
            max: None,
        }),
        Request::DescribeLimits(DescribeLimitsRequest { tenant: None }),
        Request::DescribeLimits(DescribeLimitsRequest { tenant: Some("shop".into()) }),
        Request::Publish(PublishRequest {
            txn_id: None,
            timeout_ms: 5_000,
            entries: vec![
                PublishEntry {
                    exchange_id: 20,
                    routing_key: "job.created".into(),
                    mandatory: true,
                    batch: Bytes::from_static(b"one-record batch"),
                },
                PublishEntry {
                    exchange_id: 21,
                    routing_key: String::new(),
                    mandatory: false,
                    batch: Bytes::from_static(b"another"),
                },
            ],
        }),
        Request::RevokeSessions(RevokeSessionsRequest {
            subject_kind: subject_kind::USER,
            subject: "alice".into(),
            before_ms: 1_700_000_000_000,
        }),
        Request::RevokeSessions(RevokeSessionsRequest {
            subject_kind: subject_kind::GROUP,
            subject: "ops".into(),
            before_ms: 0,
        }),
        Request::RevokeCertificate(RevokeCertificateRequest {
            issuer: Bytes::from_static(&[7; 32]),
            serial: Bytes::from_static(&[0x01, 0xab, 0xcd]),
            not_after_ms: 1_800_000_000_000,
            reason: "laptop lost".into(),
        }),
        Request::RevokeCertificate(RevokeCertificateRequest {
            issuer: Bytes::from_static(&[9; 32]),
            serial: Bytes::from_static(&[0x7f]),
            not_after_ms: 0,
            reason: String::new(),
        }),
        Request::DescribeCertificates(DescribeCertificatesRequest),
        Request::RecordCertificates(RecordCertificatesRequest {
            certificates: vec![
                SeenCertificate {
                    issuer: Bytes::from_static(&[7; 32]),
                    serial: Bytes::from_static(&[0x01, 0xab, 0xcd]),
                    principal: "alice".into(),
                    not_before_ms: 1_700_000_000_000,
                    not_after_ms: 1_800_000_000_000,
                    seen_ms: 1_750_000_000_000,
                },
                SeenCertificate {
                    issuer: Bytes::from_static(&[9; 32]),
                    serial: Bytes::from_static(&[0x7f]),
                    principal: String::new(),
                    not_before_ms: 0,
                    not_after_ms: 1,
                    seen_ms: 2,
                },
            ],
        }),
        Request::RecordCertificates(RecordCertificatesRequest { certificates: Vec::new() }),
        Request::RequestCertificate(RequestCertificateRequest {
            principal: "alice".into(),
            csr: Bytes::from_static(&[0x30, 0x82, 0x01, 0x02, 0x03]),
        }),
        Request::DescribeCertificateRequests(DescribeCertificateRequestsRequest),
        Request::RecordCertificate(RecordCertificateRequest {
            id: Bytes::from_static(&[5; 32]),
            certificate: Bytes::from_static(&[0x30, 0x82, 0x04, 0x05]),
            issuer: Bytes::from_static(&[7; 32]),
            serial: Bytes::from_static(&[0x01, 0xab, 0xcd]),
            not_before_ms: 1_700_000_000_000,
            not_after_ms: 1_800_000_000_000,
        }),
        Request::Subscribe(SubscribeRequest {
            queue_id: 9,
            consumer_tag: "worker-1".into(),
            credit_msgs: 100,
            credit_bytes: 1 << 20,
            exclusive: false,
            notify_active: false,
            resume: Some(0x8000_0000_0000_0001),
            held: None,
        }),
        Request::Subscribe(SubscribeRequest {
            queue_id: 9,
            consumer_tag: "worker-1".into(),
            credit_msgs: 100,
            credit_bytes: 1 << 20,
            exclusive: false,
            notify_active: false,
            resume: Some(0x8000_0000_0000_0001),
            held: Some(vec![(4, 6), (9, 10)]),
        }),
        Request::Subscribe(SubscribeRequest {
            queue_id: 9,
            consumer_tag: "worker-1".into(),
            credit_msgs: 0,
            credit_bytes: 1 << 20,
            exclusive: false,
            notify_active: false,
            resume: Some(0x8000_0000_0000_0001),
            held: Some(Vec::new()),
        }),
        Request::AlterUpgrade(AlterUpgradeRequest::default()),
        Request::AlterUpgrade(AlterUpgradeRequest {
            hold: Some(true),
            release_turn: Some(2),
            cluster_version: Some(cluster_version::of(0, 5)),
        }),
        Request::DescribeUpgrade(DescribeUpgradeRequest),
        // Node-internal, left out of the client vectors: last, so that
        // the others keep their correlation ids.
        Request::ReportDisk(ReportDiskRequest { node_id: 3, low: true }),
        Request::ReportDisk(ReportDiskRequest { node_id: 3, low: false }),
        Request::Turn(TurnRequest { node_id: 2, action: turn_action::CLAIM, instance: 0x8000_0000_0000_0007 }),
        Request::ReportVersion(ReportVersionRequest {
            node_id: 2,
            release: "0.5.1".into(),
            oldest: cluster_version::of(0, 4),
            newest: cluster_version::of(0, 5),
        }),
        Request::Fetch(FetchRequest {
            max_wait_ms: 500,
            min_bytes: 1,
            max_bytes: 1 << 20,
            isolation: isolation::COMMITTED,
            resources: vec![FetchResource {
                resource_id: 7,
                partitions: vec![FetchPartition { partition: 1, fetch_offset: 42, leader_term: 3, max_bytes: 4096 }],
            }],
            allow_follower: true,
            zone: Some("eu-1".into()),
        }),
        // The audit log (ADR 0149): a cluster auditor bound, and reads.
        Request::AlterRoleBindings(AlterRoleBindingsRequest {
            add: vec![RoleBindingData {
                subject_kind: subject_kind::USER,
                subject: "ida".into(),
                role: role::CLUSTER_AUDITOR,
                tenant: String::new(),
                prefix: String::new(),
            }],
            remove: vec![],
        }),
        Request::DescribeAudit(DescribeAuditRequest {
            from: None,
            limit: 0,
            tenant: None,
            principal: None,
            kind: None,
            since_ms: None,
            until_ms: None,
        }),
        Request::DescribeAudit(DescribeAuditRequest {
            from: Some(4_711),
            limit: 100,
            tenant: Some("shop".into()),
            principal: Some("user:ada".into()),
            kind: Some("change".into()),
            since_ms: Some(1_764_547_200_000),
            until_ms: Some(1_764_633_600_000),
        }),
        // Node-internal (ADR 0152), left out of the client vectors.
        Request::Forward(ForwardRequest {
            principal: "ada".into(),
            mechanism: session_mechanism::OAUTHBEARER,
            idp_groups: vec!["ops".into(), "dev".into()],
            peer: "10.0.0.7:52144".into(),
            request: encode_request(
                9,
                &Request::DeleteResource(DeleteResourceRequest { resource_id: 7, if_empty: false }),
            ),
            kafka_topic: None,
        }),
        Request::Forward(ForwardRequest {
            principal: String::new(),
            mechanism: 0,
            idp_groups: vec![],
            peer: String::new(),
            request: Bytes::new(),
            kafka_topic: None,
        }),
        // Group admin (ADR 0154).
        Request::DeleteGroups(DeleteGroupsRequest { group_ids: vec!["pipe".into()], tenant: DEFAULT_TENANT.into() }),
        Request::DeleteGroups(DeleteGroupsRequest {
            group_ids: vec!["pipe".into(), "old".into()],
            tenant: "shop".into(),
        }),
        Request::DeleteOffsets(DeleteOffsetsRequest {
            group_id: "pipe".into(),
            tenant: "shop".into(),
            resources: vec![TxnResource { resource_id: 7, partitions: vec![0, 2] }],
        }),
        // Kafka ACLs (ADR 0156).
        Request::CreateAcls(CreateAclsRequest { tenant: "shop".into(), acls: vec![sample_acl(), sample_deny()] }),
        Request::DescribeAcls(DescribeAclsRequest { tenant: "shop".into(), filter: AclFilter::default() }),
        Request::DescribeAcls(DescribeAclsRequest {
            tenant: "shop".into(),
            filter: AclFilter {
                resource_type: 2,
                resource_name: Some("orders".into()),
                pattern: acl_code::MATCH,
                principal: None,
                host: None,
                operation: acl_code::ANY,
                permission: 3,
            },
        }),
        Request::DeleteAcls(DeleteAclsRequest {
            tenant: "shop".into(),
            filters: vec![
                AclFilter { principal: Some("User:alice".into()), ..AclFilter::default() },
                AclFilter::default(),
            ],
        }),
        // DeleteRecords (ADR 0161).
        Request::DeleteRecords(DeleteRecordsRequest {
            resources: vec![DeleteRecordsResource {
                resource_id: 7,
                partitions: vec![
                    DeleteRecordsPartition { partition: 0, offset: 120 },
                    DeleteRecordsPartition { partition: 2, offset: delete_records::HIGH_WATERMARK },
                ],
            }],
            timeout_ms: 30_000,
        }),
        // Kafka group configs.
        Request::AlterGroupConfigs(AlterGroupConfigsRequest {
            group: "pipe".into(),
            tenant: "shop".into(),
            set: vec![("share.delivery.count.limit".into(), "7".into())],
            delete: vec!["share.record.lock.duration.ms".into()],
            validate_only: false,
        }),
        Request::AlterGroupConfigs(AlterGroupConfigsRequest {
            group: "pipe".into(),
            tenant: DEFAULT_TENANT.into(),
            set: vec![("share.auto.offset.reset".into(), "earliest".into())],
            delete: vec![],
            validate_only: true,
        }),
        Request::DescribeGroupConfigs(DescribeGroupConfigsRequest {
            groups: vec!["pipe".into(), "batch".into()],
            tenant: "shop".into(),
        }),
        // Share states, between nodes.
        Request::ReadShareState(ReadShareStateRequest {
            group: "pipe".into(),
            tenant: "shop".into(),
            resource: 1_099_511_627_776,
            partition: 3,
            leader_epoch: 4,
        }),
        Request::WriteShareState(WriteShareStateRequest {
            group: "pipe".into(),
            tenant: DEFAULT_TENANT.into(),
            resource: 1_099_511_627_776,
            partition: 3,
            leader_epoch: 4,
            state_epoch: 1,
            write: 7,
            start_offset: 120,
            batches: vec![
                ShareStateBatch { first: 120, last: 124, delivery_count: 1, state: share_batch_state::ACKNOWLEDGED },
                ShareStateBatch { first: 125, last: 125, delivery_count: 5, state: share_batch_state::ARCHIVED },
                ShareStateBatch { first: 126, last: 130, delivery_count: 2, state: share_batch_state::AVAILABLE },
            ],
        }),
    ]
}

/// A Kafka ACL entry: alice may read the topic `orders`.
fn sample_acl() -> AclBinding {
    AclBinding {
        resource_type: 2,
        resource_name: "orders".into(),
        pattern: 3,
        principal: "User:alice".into(),
        host: "*".into(),
        operation: 3,
        permission: 3,
    }
}

/// A Kafka ACL entry: the group ops may not write to topics starting with `pay`, from one host.
fn sample_deny() -> AclBinding {
    AclBinding {
        resource_type: 2,
        resource_name: "pay".into(),
        pattern: 4,
        principal: "Group:ops".into(),
        host: "10.0.0.7".into(),
        operation: 4,
        permission: 2,
    }
}

/// One response of every shape, with the API key it answers.
pub fn responses() -> Vec<(ApiKey, Response)> {
    vec![
        (
            ApiKey::API_VERSIONS,
            Response::ApiVersions(ApiVersionsResponse {
                versions: ApiKey::SUPPORTED.to_vec(),
                features: vec!["streams".into()],
            }),
        ),
        (ApiKey::METADATA, Response::Metadata(MetadataResponse::default())),
        (
            ApiKey::METADATA,
            Response::Metadata(MetadataResponse {
                brokers: vec![Broker { node_id: 1, host: "n1".into(), port: 9092, rack: String::new() }],
                resources: vec![
                    ResourceMetadata {
                        error: ErrorCode::NONE,
                        name: "orders".into(),
                        tenant: "shop".into(),
                        resource_id: 7,
                        kind: kind::STREAM,
                        partitions: vec![PartitionMetadata {
                            partition: 0,
                            leader: 1,
                            leader_term: 4,
                            voters: vec![1, 2, 3],
                            // Tags 0 and 1 (ADR 0121).
                            pinned_leader: 2,
                            placed: true,
                        }],
                        exchange: None,
                    },
                    ResourceMetadata {
                        error: ErrorCode::NONE,
                        name: "events".into(),
                        tenant: "shop".into(),
                        resource_id: 12,
                        kind: kind::EXCHANGE,
                        partitions: vec![],
                        exchange: Some(ExchangeMetadata {
                            exchange_type: exchange_type::HEADERS,
                            bindings: vec![BindingMetadata {
                                queue_id: 9,
                                binding_key: "eu.#".into(),
                                header_match: vec![
                                    (Bytes::from_static(b"region"), Some(Bytes::from_static(b"eu"))),
                                    (Bytes::from_static(b"trace"), None),
                                ],
                                match_all: false,
                            }],
                        }),
                    },
                    // The smallest bindings: empty keys, no headers.
                    ResourceMetadata {
                        error: ErrorCode::NONE,
                        name: "f".into(),
                        tenant: "shop".into(),
                        resource_id: 13,
                        kind: kind::EXCHANGE,
                        partitions: vec![],
                        exchange: Some(ExchangeMetadata {
                            exchange_type: exchange_type::FANOUT,
                            bindings: [10, 11]
                                .map(|queue_id| BindingMetadata {
                                    queue_id,
                                    binding_key: String::new(),
                                    header_match: vec![],
                                    match_all: true,
                                })
                                .to_vec(),
                        }),
                    },
                    ResourceMetadata {
                        error: ErrorCode::UNKNOWN_RESOURCE,
                        name: "missing".into(),
                        tenant: "shop".into(),
                        resource_id: 0,
                        kind: kind::STREAM,
                        partitions: vec![],
                        exchange: None,
                    },
                ],
            }),
        ),
        (
            ApiKey::PRODUCE,
            Response::Produce(ProduceResponse {
                throttle_ms: 0,
                resources: vec![ProduceResourceResponse {
                    resource_id: 7,
                    partitions: vec![
                        ProducePartitionResponse {
                            partition: 0,
                            error: ErrorCode::NONE,
                            base_offset: 100,
                            append_ts: -1,
                            error_msg: None,
                            leader_hint: None,
                        },
                        ProducePartitionResponse {
                            partition: 1,
                            error: ErrorCode::NOT_LEADER,
                            base_offset: 0,
                            append_ts: -1,
                            error_msg: Some("not the leader".into()),
                            leader_hint: Some(LeaderHint { leader: 2, term: 9 }),
                        },
                    ],
                }],
            }),
        ),
        (
            ApiKey::FETCH,
            Response::Fetch(FetchResponse {
                throttle_ms: 10,
                resources: vec![FetchResourceResponse {
                    resource_id: 7,
                    partitions: vec![FetchPartitionResponse {
                        partition: 1,
                        error: ErrorCode::NONE,
                        high_watermark: 50,
                        last_stable_offset: 50,
                        log_start_offset: 0,
                        aborted_txns: vec![AbortedTxn { producer_id: 5, first_offset: 44 }],
                        records: Bytes::from_static(b"raw segment bytes"),
                        leader_hint: None,
                        preferred_replica: None,
                    }],
                }],
            }),
        ),
        (
            ApiKey::FIND_COORDINATOR,
            Response::FindCoordinator(FindCoordinatorResponse {
                error: ErrorCode::NONE,
                node_id: 2,
                host: "n2".into(),
                port: 9000,
                error_msg: None,
                voters: Vec::new(),
            }),
        ),
        (
            ApiKey::FIND_COORDINATOR,
            Response::FindCoordinator(FindCoordinatorResponse {
                error: ErrorCode::COORDINATOR_NOT_AVAILABLE,
                node_id: 0,
                host: String::new(),
                port: 0,
                error_msg: Some("no leader".into()),
                voters: Vec::new(),
            }),
        ),
        (
            ApiKey::INIT_PRODUCER,
            Response::InitProducer(InitProducerResponse {
                error: ErrorCode::NONE,
                producer_id: 4711,
                producer_epoch: 0,
                leader_hint: None,
            }),
        ),
        (
            ApiKey::INIT_PRODUCER,
            Response::InitProducer(InitProducerResponse {
                error: ErrorCode::NOT_LEADER,
                producer_id: 0,
                producer_epoch: 0,
                leader_hint: Some(LeaderHint { leader: 3, term: 2 }),
            }),
        ),
        (
            ApiKey::ADD_PARTITIONS_TO_TXN,
            Response::AddPartitionsToTxn(AddPartitionsToTxnResponse {
                resources: vec![TxnResourceResult {
                    resource_id: 7,
                    partitions: vec![
                        TxnPartitionResult { partition: 0, error: ErrorCode::NONE },
                        TxnPartitionResult { partition: 1, error: ErrorCode::CONCURRENT_TRANSACTIONS },
                    ],
                }],
            }),
        ),
        (
            ApiKey::DESCRIBE_NODES,
            Response::DescribeNodes(DescribeNodesResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                nodes: vec![NodeEntry {
                    node_id: 2,
                    peer: "10.0.0.2:7000".into(),
                    client: "10.0.0.2:9000".into(),
                    state: node_state::DRAINING,
                    replicas: 3,
                    moving: 1,
                }],
            }),
        ),
        (
            ApiKey::REMOVE_NODE,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::END_TXN,
            Response::EndTxn(EndTxnResponse { error: ErrorCode::NONE, producer_id: 17, producer_epoch: 3 }),
        ),
        (
            ApiKey::WRITE_TXN_MARKERS,
            Response::WriteTxnMarkers(WriteTxnMarkersResponse {
                markers: vec![MarkerResult {
                    producer_id: 17,
                    resources: vec![TxnResourceResult {
                        resource_id: 7,
                        partitions: vec![TxnPartitionResult { partition: 1, error: ErrorCode::COORDINATOR_FENCED }],
                    }],
                }],
            }),
        ),
        (
            ApiKey::SUBSCRIBE,
            Response::Subscribe(SubscribeResponse {
                error: ErrorCode::NONE,
                subscription_id: 3,
                leader_hint: None,
                standby: false,
                consumer_id: 0,
            }),
        ),
        (
            ApiKey::SUBSCRIBE,
            Response::Subscribe(SubscribeResponse {
                error: ErrorCode::NONE,
                subscription_id: 4,
                leader_hint: None,
                standby: true,
                consumer_id: 0,
            }),
        ),
        (ApiKey::ACK, Response::Outcome(OutcomeResponse { error: ErrorCode::NONE, leader_hint: None })),
        (
            ApiKey::CREATE_QUEUE,
            Response::Create(CreateResponse {
                error: ErrorCode::RESOURCE_EXISTS,
                resource_id: 1 << 40,
                error_msg: Some("jobs exists".into()),
                leader_hint: Some(LeaderHint { leader: 2, term: 3 }),
            }),
        ),
        (ApiKey::BIND, Response::Outcome(OutcomeResponse { error: ErrorCode::NONE, leader_hint: None })),
        (
            ApiKey::DELETE_RESOURCE,
            Response::Admin(AdminResponse {
                error: ErrorCode::INVALID_REQUEST,
                error_msg: Some("configured".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::ALTER_CONFIGS,
            Response::Admin(AdminResponse {
                error: ErrorCode::NOT_LEADER,
                error_msg: None,
                leader_hint: Some(LeaderHint { leader: 1, term: 9 }),
            }),
        ),
        (
            ApiKey::DESCRIBE_CONFIGS,
            Response::DescribeConfigs(DescribeConfigsResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                resources: vec![
                    ResourceConfigs {
                        resource_id: 1 << 40,
                        error: ErrorCode::NONE,
                        configs: vec![ConfigEntry {
                            key: "ack.timeout.ms".into(),
                            value: "5000".into(),
                            source: config_source::DYNAMIC,
                        }],
                    },
                    ResourceConfigs { resource_id: 9, error: ErrorCode::UNKNOWN_RESOURCE, configs: vec![] },
                ],
            }),
        ),
        (
            ApiKey::GROUP_HEARTBEAT,
            Response::GroupHeartbeat(GroupHeartbeatResponse {
                throttle_ms: 0,
                error: ErrorCode::NONE,
                member_id: "m1.2".into(),
                member_epoch: 5,
                heartbeat_interval_ms: 3_000,
                assignment: Some(vec![TxnResource { resource_id: 7, partitions: vec![1] }]),
            }),
        ),
        (
            ApiKey::ADD_OFFSETS_TO_TXN,
            Response::CommitOffsets(CommitOffsetsResponse {
                resources: vec![TxnResourceResult {
                    resource_id: 7,
                    partitions: vec![TxnPartitionResult { partition: 0, error: ErrorCode::UNKNOWN_MEMBER_ID }],
                }],
            }),
        ),
        (
            ApiKey::OFFSET_FETCH,
            Response::OffsetFetch(OffsetFetchResponse {
                resources: vec![OffsetFetchResource {
                    resource_id: 7,
                    partitions: vec![
                        OffsetFetchPartition {
                            partition: 0,
                            error: ErrorCode::NONE,
                            offset: 42,
                            leader_term: 3,
                            metadata: Some("m".into()),
                        },
                        OffsetFetchPartition {
                            partition: 1,
                            error: ErrorCode::UNSTABLE_OFFSET_COMMIT,
                            offset: NO_OFFSET,
                            leader_term: 0,
                            metadata: None,
                        },
                    ],
                }],
            }),
        ),
        (
            ApiKey::NACK,
            Response::Outcome(OutcomeResponse {
                error: ErrorCode::NOT_LEADER,
                leader_hint: Some(LeaderHint { leader: 2, term: 4 }),
            }),
        ),
        (
            ApiKey::SASL_HANDSHAKE,
            Response::SaslHandshake(SaslHandshakeResponse {
                error: ErrorCode::UNSUPPORTED_SASL_MECHANISM,
                mechanisms: vec!["SCRAM-SHA-512".into(), "OAUTHBEARER".into()],
            }),
        ),
        (
            ApiKey::SASL_AUTHENTICATE,
            Response::SaslAuthenticate(SaslAuthenticateResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                auth_bytes: Bytes::from_static(b"v=abc"),
                session_lifetime_ms: 3_600_000,
            }),
        ),
        (
            ApiKey::SASL_AUTHENTICATE,
            Response::SaslAuthenticate(SaslAuthenticateResponse {
                error: ErrorCode::AUTHENTICATION_FAILED,
                error_msg: Some("authentication failed".into()),
                auth_bytes: Bytes::new(),
                session_lifetime_ms: 0,
            }),
        ),
        (
            ApiKey::ALTER_USER,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::DESCRIBE_USERS,
            Response::DescribeUsers(DescribeUsersResponse {
                error: ErrorCode::NONE,
                leader_hint: Some(LeaderHint { leader: 1, term: 2 }),
                users: vec![
                    UserEntry { name: "alice".into(), mechanism: "SCRAM-SHA-512".into(), iterations: 4096, source: 1 },
                    UserEntry { name: "ops".into(), mechanism: "SCRAM-SHA-512".into(), iterations: 8192, source: 2 },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_CERTIFICATES,
            Response::DescribeCertificates(DescribeCertificatesResponse {
                error: ErrorCode::NONE,
                leader_hint: Some(LeaderHint { leader: 1, term: 2 }),
                now_ms: 1_750_000_000_000,
                certificates: vec![
                    CertificateEntry {
                        issuer: Bytes::from_static(&[7; 32]),
                        serial: Bytes::from_static(&[0x01, 0xab, 0xcd]),
                        principal: "alice".into(),
                        not_before_ms: 1_700_000_000_000,
                        not_after_ms: 1_800_000_000_000,
                        first_seen_ms: 1_701_000_000_000,
                        last_seen_ms: 1_749_000_000_000,
                        state: certificate_state::VALID,
                        reason: String::new(),
                        revoked_at_ms: 0,
                    },
                    CertificateEntry {
                        issuer: Bytes::from_static(&[9; 32]),
                        serial: Bytes::from_static(&[0x7f]),
                        principal: String::new(),
                        not_before_ms: 0,
                        not_after_ms: 1_800_000_000_000,
                        first_seen_ms: 0,
                        last_seen_ms: 0,
                        state: certificate_state::REVOKED,
                        reason: "laptop lost".into(),
                        revoked_at_ms: 1_749_500_000_000,
                    },
                ],
            }),
        ),
        (
            ApiKey::CREATE_TOKEN,
            Response::CreateToken(CreateTokenResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                leader_hint: None,
                id: 41,
                expires_at_ms: 1_757_776_000_000,
            }),
        ),
        (
            ApiKey::CREATE_TOKEN,
            Response::CreateToken(CreateTokenResponse {
                error: ErrorCode::NOT_LEADER,
                error_msg: None,
                leader_hint: Some(LeaderHint { leader: 2, term: 7 }),
                id: 0,
                expires_at_ms: 0,
            }),
        ),
        (
            ApiKey::DESCRIBE_TOKENS,
            Response::DescribeTokens(DescribeTokensResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                tokens: vec![
                    TokenEntry {
                        id: 41,
                        name: "ci".into(),
                        owner: "alice".into(),
                        created_at_ms: 1_749_995_000_000,
                        expires_at_ms: 1_757_776_000_000,
                        created_by: "admin".into(),
                    },
                    TokenEntry {
                        id: 42,
                        name: "laptop".into(),
                        owner: "bob".into(),
                        created_at_ms: 1_749_996_000_000,
                        expires_at_ms: 1_752_588_000_000,
                        created_by: "bob".into(),
                    },
                ],
            }),
        ),
        (
            ApiKey::REVOKE_TOKEN,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::ALTER_QUOTA,
            Response::Admin(AdminResponse {
                error: ErrorCode::UNAUTHORIZED,
                error_msg: Some("a cluster admin set this limit".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::DESCRIBE_QUOTAS,
            Response::DescribeQuotas(DescribeQuotasResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                counted_at_ms: Some(1_800_000_000_000),
                quotas: vec![
                    QuotaEntry {
                        tenant: "shop".into(),
                        prefix: "".into(),
                        bytes: Some(1 << 30),
                        set_by_cluster_admin: true,
                        full: false,
                        used_bytes: Some(4096),
                    },
                    QuotaEntry {
                        tenant: "shop".into(),
                        prefix: "orders.".into(),
                        bytes: Some(1024),
                        set_by_cluster_admin: false,
                        full: true,
                        used_bytes: Some(2048),
                    },
                    QuotaEntry {
                        tenant: "lab".into(),
                        prefix: "".into(),
                        bytes: None,
                        set_by_cluster_admin: false,
                        full: false,
                        used_bytes: None,
                    },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_QUOTAS,
            Response::DescribeQuotas(DescribeQuotasResponse {
                error: ErrorCode::NOT_LEADER,
                leader_hint: Some(LeaderHint { leader: 2, term: 7 }),
                counted_at_ms: None,
                quotas: vec![],
            }),
        ),
        (
            ApiKey::ALTER_RATE,
            Response::Admin(AdminResponse {
                error: ErrorCode::UNAUTHORIZED,
                error_msg: Some("a cluster admin set this rate".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::ALTER_CONNECTION_LIMIT,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::DESCRIBE_LIMITS,
            Response::DescribeLimits(DescribeLimitsResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                rates: vec![
                    RateEntry {
                        tenant: "shop".into(),
                        subject: None,
                        in_bps: Some(1 << 20),
                        out_bps: None,
                        set_by_cluster_admin: true,
                    },
                    RateEntry {
                        tenant: "shop".into(),
                        subject: Some(SubjectRef { group: true, name: "ops".into() }),
                        in_bps: Some(1_000),
                        out_bps: Some(2_000),
                        set_by_cluster_admin: false,
                    },
                ],
                connection_limits: vec![
                    ConnectionLimitEntry { subject: None, max: 100 },
                    ConnectionLimitEntry { subject: Some(SubjectRef { group: false, name: "ada".into() }), max: 2 },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_LIMITS,
            Response::DescribeLimits(DescribeLimitsResponse {
                error: ErrorCode::NOT_LEADER,
                leader_hint: Some(LeaderHint { leader: 2, term: 7 }),
                rates: vec![],
                connection_limits: vec![],
            }),
        ),
        (
            ApiKey::RENEW_CERTIFICATE,
            Response::RenewCertificate(RenewCertificateResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                leader_hint: None,
                chain: vec![Bytes::from_static(b"the new certificate"), Bytes::from_static(b"the renewal CA")],
                not_after_ms: 1_757_776_000_000,
            }),
        ),
        (
            ApiKey::RENEW_CERTIFICATE,
            Response::RenewCertificate(RenewCertificateResponse {
                error: ErrorCode::NOT_LEADER,
                error_msg: None,
                leader_hint: Some(LeaderHint { leader: 2, term: 7 }),
                chain: vec![],
                not_after_ms: 0,
            }),
        ),
        (
            ApiKey::DESCRIBE_SESSIONS,
            Response::DescribeSessions(DescribeSessionsResponse {
                error: ErrorCode::NONE,
                node_id: 2,
                now_ms: 1_750_000_000_000,
                sessions: vec![
                    SessionEntry {
                        principal_kind: session_principal::USER,
                        name: "alice".into(),
                        groups: vec!["ops".into(), "payments".into()],
                        mechanism: session_mechanism::OAUTHBEARER,
                        peer: "10.0.0.7:51234".into(),
                        connected_ms: 1_749_990_000_000,
                        credential_ms: 1_749_999_000_000,
                        expires_ms: 1_750_003_600_000,
                        token_id: None,
                    },
                    SessionEntry {
                        principal_kind: session_principal::USER,
                        name: "alice".into(),
                        groups: vec![],
                        mechanism: session_mechanism::TOKEN,
                        peer: "10.0.0.8:40222".into(),
                        connected_ms: 1_749_995_000_000,
                        credential_ms: 1_749_995_000_000,
                        expires_ms: 1_757_776_000_000,
                        token_id: Some(41),
                    },
                    SessionEntry {
                        principal_kind: session_principal::NODE,
                        name: "3".into(),
                        groups: vec![],
                        mechanism: session_mechanism::CERTIFICATE,
                        peer: "10.0.0.3:40100".into(),
                        connected_ms: 1_749_000_000_000,
                        credential_ms: 1_749_000_000_000,
                        expires_ms: 0,
                        token_id: None,
                    },
                ],
            }),
        ),
        (
            ApiKey::RECORD_CERTIFICATES,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::REQUEST_CERTIFICATE,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::RECORD_CERTIFICATE,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::DESCRIBE_CERTIFICATE_REQUESTS,
            Response::DescribeCertificateRequests(DescribeCertificateRequestsResponse {
                error: ErrorCode::NONE,
                leader_hint: Some(LeaderHint { leader: 1, term: 2 }),
                now_ms: 1_750_000_000_000,
                requests: vec![
                    CertificateRequestEntry {
                        id: Bytes::from_static(&[5; 32]),
                        principal: "alice".into(),
                        csr: Bytes::from_static(&[0x30, 0x82, 0x01, 0x02, 0x03]),
                        requested_by: "admin".into(),
                        requested_at_ms: 1_749_000_000_000,
                        expires_at_ms: 1_749_604_800_000,
                        state: certificate_request_state::SIGNED,
                        certificate: Bytes::from_static(&[0x30, 0x82, 0x04, 0x05]),
                        signed_at_ms: 1_749_100_000_000,
                    },
                    CertificateRequestEntry {
                        id: Bytes::from_static(&[6; 32]),
                        principal: "bob".into(),
                        csr: Bytes::from_static(&[0x30, 0x01]),
                        requested_by: "admin".into(),
                        requested_at_ms: 1_749_200_000_000,
                        expires_at_ms: 1_749_804_800_000,
                        state: certificate_request_state::PENDING,
                        certificate: Bytes::new(),
                        signed_at_ms: 0,
                    },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_TENANTS,
            Response::DescribeTenants(DescribeTenantsResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                tenants: vec![
                    TenantEntry { name: "default".into(), source: config_source::STATIC, resources: 3 },
                    TenantEntry { name: "shop".into(), source: config_source::DYNAMIC, resources: 0 },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_ROLE_BINDINGS,
            Response::DescribeRoleBindings(DescribeRoleBindingsResponse {
                error: ErrorCode::NOT_LEADER,
                leader_hint: Some(LeaderHint { leader: 3, term: 9 }),
                bindings: vec![(
                    RoleBindingData {
                        subject_kind: subject_kind::USER,
                        subject: "root".into(),
                        role: role::CLUSTER_ADMIN,
                        tenant: String::new(),
                        prefix: String::new(),
                    },
                    config_source::STATIC,
                )],
            }),
        ),
        (
            ApiKey::WHO_AM_I,
            Response::WhoAmI(WhoAmIResponse {
                kind: principal_kind::USER,
                name: "bob".into(),
                groups: vec!["ops".into(), "dev".into()],
                bindings: vec![RoleBindingData {
                    subject_kind: subject_kind::GROUP,
                    subject: "ops".into(),
                    role: role::VIEWER,
                    tenant: "shop".into(),
                    prefix: String::new(),
                }],
            }),
        ),
        (
            ApiKey::CREATE_TENANT,
            Response::Admin(AdminResponse {
                error: ErrorCode::UNAUTHORIZED,
                error_msg: Some("no".into()),
                leader_hint: None,
            }),
        ),
        (ApiKey::DESCRIBE_METRICS, Response::DescribeMetrics(Box::new(metrics()))),
        (
            ApiKey::SUBSCRIBE,
            Response::Subscribe(SubscribeResponse {
                error: ErrorCode::NOT_LEADER,
                subscription_id: 0,
                leader_hint: Some(LeaderHint { leader: 2, term: 8 }),
                standby: false,
                consumer_id: 0,
            }),
        ),
        (
            ApiKey::FETCH,
            Response::Fetch(FetchResponse {
                throttle_ms: 0,
                resources: vec![FetchResourceResponse {
                    resource_id: 7,
                    partitions: vec![FetchPartitionResponse {
                        partition: 0,
                        error: ErrorCode::NOT_LEADER,
                        high_watermark: 0,
                        last_stable_offset: 0,
                        log_start_offset: 0,
                        aborted_txns: vec![],
                        records: Bytes::new(),
                        leader_hint: Some(LeaderHint { leader: 3, term: 5 }),
                        preferred_replica: None,
                    }],
                }],
            }),
        ),
        (ApiKey::PRODUCE, Response::Error(ErrorCode::UNAUTHORIZED)),
        (
            ApiKey::PRODUCE,
            Response::Refused { code: ErrorCode::UNAUTHORIZED, message: "no producer role for orders in shop".into() },
        ),
        (ApiKey::FETCH, Response::Error(ErrorCode::UNSUPPORTED_VERSION)),
        (ApiKey::METADATA, Response::Error(ErrorCode::CORRUPT_BATCH)),
        (
            ApiKey::PUBLISH,
            Response::Publish(PublishResponse {
                throttle_ms: 0,
                entries: vec![
                    PublishResult {
                        error: ErrorCode::NONE,
                        routed: vec![
                            RoutedMessage {
                                queue_id: 9,
                                name: "orders".into(),
                                error: ErrorCode::NONE,
                                base_offset: 41,
                            },
                            RoutedMessage {
                                queue_id: 10,
                                name: String::new(),
                                error: ErrorCode::REQUEST_TIMED_OUT,
                                base_offset: 0,
                            },
                        ],
                    },
                    PublishResult { error: ErrorCode::UNROUTABLE, routed: vec![] },
                ],
            }),
        ),
        (
            ApiKey::PUBLISH,
            Response::Publish(PublishResponse {
                throttle_ms: 0,
                entries: vec![PublishResult { error: ErrorCode::UNAUTHORIZED, routed: vec![] }],
            }),
        ),
        (
            ApiKey::LIST_OFFSETS,
            Response::ListOffsets(ListOffsetsResponse {
                resources: vec![ListOffsetsResourceResponse {
                    resource_id: 7,
                    partitions: vec![
                        ListOffsetsPartitionResponse {
                            partition: 0,
                            error: ErrorCode::NONE,
                            offset: 12,
                            timestamp: -1,
                            leader_hint: None,
                        },
                        ListOffsetsPartitionResponse {
                            partition: 2,
                            error: ErrorCode::NONE,
                            offset: 40,
                            timestamp: 1_700_000_000_250,
                            leader_hint: None,
                        },
                        ListOffsetsPartitionResponse {
                            partition: 1,
                            error: ErrorCode::NOT_LEADER,
                            offset: 0,
                            timestamp: -1,
                            leader_hint: Some(LeaderHint { leader: 3, term: 8 }),
                        },
                    ],
                }],
            }),
        ),
        (
            ApiKey::PURGE_QUEUE,
            Response::QueueAction(QueueActionResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                count: 4_096,
                up_to: 9_000,
                more: true,
                leader_hint: None,
            }),
        ),
        (
            ApiKey::REQUEUE,
            Response::QueueAction(QueueActionResponse {
                error: ErrorCode::NOT_LEADER,
                error_msg: Some("not the queue's leader".into()),
                count: 0,
                up_to: 0,
                more: false,
                leader_hint: Some(LeaderHint { leader: 2, term: 4 }),
            }),
        ),
        (
            ApiKey::SUBSCRIBE,
            Response::Subscribe(SubscribeResponse {
                error: ErrorCode::NONE,
                subscription_id: 5,
                leader_hint: None,
                standby: false,
                consumer_id: 0x8000_0000_0000_0001,
            }),
        ),
        (
            ApiKey::ALTER_UPGRADE,
            Response::Admin(AdminResponse {
                error: ErrorCode::INVALID_REQUEST,
                error_msg: Some("node 3 supports cluster versions up to 0.4".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::DESCRIBE_UPGRADE,
            Response::DescribeUpgrade(DescribeUpgradeResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                cluster_version: Some(cluster_version::of(0, 4)),
                held: false,
                turn: Some(UpgradeTurn { node_id: 2, since_ms: 1_795_000_000_000 }),
                nodes: vec![
                    UpgradeNode {
                        node_id: 1,
                        release: "0.5.1".into(),
                        oldest: cluster_version::of(0, 4),
                        newest: cluster_version::of(0, 5),
                    },
                    UpgradeNode { node_id: 2, release: String::new(), oldest: 0, newest: 0 },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_UPGRADE,
            Response::DescribeUpgrade(DescribeUpgradeResponse {
                error: ErrorCode::NOT_LEADER,
                leader_hint: Some(LeaderHint { leader: 3, term: 7 }),
                cluster_version: None,
                held: true,
                turn: None,
                nodes: Vec::new(),
            }),
        ),
        (
            ApiKey::REPORT_DISK,
            Response::Admin(AdminResponse {
                error: ErrorCode::UNAUTHORIZED,
                error_msg: Some("node 2 reports only for itself, not for node 3".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::TURN,
            Response::Admin(AdminResponse {
                error: ErrorCode::TURN_UNAVAILABLE,
                error_msg: Some("node 1 holds the restart turn".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::REPORT_VERSION,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::FETCH,
            Response::Fetch(FetchResponse {
                throttle_ms: 0,
                resources: vec![FetchResourceResponse {
                    resource_id: 7,
                    partitions: vec![FetchPartitionResponse {
                        partition: 1,
                        error: ErrorCode::NOT_LEADER,
                        high_watermark: 0,
                        last_stable_offset: 0,
                        log_start_offset: 0,
                        aborted_txns: vec![],
                        records: Bytes::new(),
                        leader_hint: Some(LeaderHint { leader: 3, term: 5 }),
                        preferred_replica: Some(2),
                    }],
                }],
            }),
        ),
        (
            ApiKey::FIND_COORDINATOR,
            Response::FindCoordinator(FindCoordinatorResponse {
                error: ErrorCode::NONE,
                node_id: 2,
                host: "n2".into(),
                port: 9000,
                error_msg: None,
                voters: vec![1, 2, 3],
            }),
        ),
        (
            ApiKey::DESCRIBE_AUDIT,
            Response::DescribeAudit(DescribeAuditResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                records: vec![
                    AuditRecord {
                        offset: 41,
                        time_ms: 1_764_590_400_000,
                        node: 1,
                        kind: "change".into(),
                        principal: "user:ada".into(),
                        mechanism: Some("scram".into()),
                        group: Some("ops".into()),
                        tenant: "shop".into(),
                        action: "create_stream".into(),
                        resource: "orders".into(),
                        before: String::new(),
                        after: "{\"partitions\":6}".into(),
                        outcome: None,
                        peer: String::new(),
                        count: 1,
                        meta_index: Some(4_711),
                        prev_hash: Bytes::from_static(&[0x11; 32]),
                        hash: Bytes::from_static(&[0x22; 32]),
                    },
                    AuditRecord {
                        offset: 42,
                        time_ms: 1_764_590_401_000,
                        node: 2,
                        kind: "sign_in_refused".into(),
                        principal: "user:eve".into(),
                        mechanism: Some("scram".into()),
                        group: None,
                        tenant: String::new(),
                        action: "sign_in".into(),
                        resource: String::new(),
                        before: String::new(),
                        after: String::new(),
                        outcome: Some(ErrorCode::UNAUTHORIZED.0),
                        peer: "10.0.0.9:51234".into(),
                        count: 17,
                        meta_index: None,
                        prev_hash: Bytes::from_static(&[0x22; 32]),
                        hash: Bytes::from_static(&[0x33; 32]),
                    },
                ],
                next: 43,
            }),
        ),
        (
            ApiKey::DESCRIBE_AUDIT,
            Response::DescribeAudit(DescribeAuditResponse {
                error: ErrorCode::NOT_LEADER,
                leader_hint: Some(LeaderHint { leader: 3, term: 9 }),
                records: vec![],
                next: 0,
            }),
        ),
        // Node-internal (ADR 0152), left out of the client vectors.
        (
            ApiKey::FORWARD,
            Response::Forward(ForwardResponse {
                response: encode_response(
                    9,
                    &Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
                ),
            }),
        ),
        (ApiKey::FORWARD, Response::Refused { code: ErrorCode::UNAUTHORIZED, message: "only nodes".into() }),
        // Group admin (ADR 0154).
        (
            ApiKey::DELETE_GROUPS,
            Response::DeleteGroups(DeleteGroupsResponse {
                results: vec![
                    DeleteGroupResult { group_id: "pipe".into(), error: ErrorCode::NONE },
                    DeleteGroupResult { group_id: "busy".into(), error: ErrorCode::GROUP_NOT_EMPTY },
                    DeleteGroupResult { group_id: "none".into(), error: ErrorCode::GROUP_NOT_FOUND },
                ],
            }),
        ),
        (
            ApiKey::DELETE_OFFSETS,
            Response::DeleteOffsets(DeleteOffsetsResponse {
                error: ErrorCode::NONE,
                resources: vec![TxnResourceResult {
                    resource_id: 7,
                    partitions: vec![
                        TxnPartitionResult { partition: 0, error: ErrorCode::NONE },
                        TxnPartitionResult { partition: 2, error: ErrorCode::GROUP_SUBSCRIBED_TO_TOPIC },
                    ],
                }],
            }),
        ),
        (
            ApiKey::DELETE_OFFSETS,
            Response::DeleteOffsets(DeleteOffsetsResponse { error: ErrorCode::GROUP_NOT_FOUND, resources: vec![] }),
        ),
        // Kafka ACLs (ADR 0156).
        (
            ApiKey::CREATE_ACLS,
            Response::Admin(AdminResponse { error: ErrorCode::NONE, error_msg: None, leader_hint: None }),
        ),
        (
            ApiKey::DESCRIBE_ACLS,
            Response::DescribeAcls(DescribeAclsResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                leader_hint: None,
                acls: vec![sample_acl(), sample_deny()],
            }),
        ),
        (
            ApiKey::DESCRIBE_ACLS,
            Response::DescribeAcls(DescribeAclsResponse {
                error: ErrorCode::NOT_LEADER,
                error_msg: None,
                leader_hint: Some(LeaderHint { leader: 2, term: 5 }),
                acls: vec![],
            }),
        ),
        (
            ApiKey::DELETE_ACLS,
            Response::DeleteAcls(DeleteAclsResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                leader_hint: None,
                results: vec![vec![sample_acl()], vec![sample_deny()]],
            }),
        ),
        (
            ApiKey::DELETE_ACLS,
            Response::DeleteAcls(DeleteAclsResponse {
                error: ErrorCode::UNSUPPORTED_VERSION,
                error_msg: Some("ACLs need cluster version 0.5".into()),
                leader_hint: None,
                results: vec![],
            }),
        ),
        (
            ApiKey::DELETE_RECORDS,
            Response::DeleteRecords(DeleteRecordsResponse {
                resources: vec![DeleteRecordsResourceResponse {
                    resource_id: 7,
                    partitions: vec![
                        DeleteRecordsPartitionResponse {
                            partition: 0,
                            error: ErrorCode::NONE,
                            low_watermark: 120,
                            leader_hint: None,
                        },
                        DeleteRecordsPartitionResponse {
                            partition: 2,
                            error: ErrorCode::NOT_LEADER,
                            low_watermark: 0,
                            leader_hint: Some(LeaderHint { leader: 3, term: 4 }),
                        },
                    ],
                }],
            }),
        ),
        (
            ApiKey::ALTER_GROUP_CONFIGS,
            Response::Admin(AdminResponse {
                error: ErrorCode::UNSUPPORTED_VERSION,
                error_msg: Some("group configs need cluster version 0.5".into()),
                leader_hint: None,
            }),
        ),
        (
            ApiKey::DESCRIBE_GROUP_CONFIGS,
            Response::DescribeGroupConfigs(DescribeGroupConfigsResponse {
                error: ErrorCode::NONE,
                error_msg: None,
                leader_hint: None,
                groups: vec![
                    GroupConfigsResult {
                        group: "pipe".into(),
                        error: ErrorCode::NONE,
                        configs: vec![
                            GroupConfigEntry {
                                key: "share.delivery.count.limit".into(),
                                value: Some("7".into()),
                                source: group_config_source::GROUP,
                            },
                            GroupConfigEntry {
                                key: "share.record.lock.duration.ms".into(),
                                value: Some("15000".into()),
                                source: group_config_source::CLUSTER,
                            },
                            GroupConfigEntry {
                                key: "streams.assignor.name".into(),
                                value: None,
                                source: group_config_source::KAFKA,
                            },
                        ],
                    },
                    GroupConfigsResult { group: String::new(), error: ErrorCode::INVALID_REQUEST, configs: vec![] },
                ],
            }),
        ),
        (
            ApiKey::DESCRIBE_GROUP_CONFIGS,
            Response::DescribeGroupConfigs(DescribeGroupConfigsResponse {
                error: ErrorCode::NOT_LEADER,
                error_msg: None,
                leader_hint: Some(LeaderHint { leader: 3, term: 4 }),
                groups: vec![],
            }),
        ),
        (
            ApiKey::READ_SHARE_STATE,
            Response::ReadShareState(ReadShareStateResponse {
                error: ErrorCode::NONE,
                leader_hint: None,
                found: true,
                leader_epoch: 4,
                state_epoch: 1,
                write: 7,
                start_offset: 120,
                batches: vec![ShareStateBatch {
                    first: 125,
                    last: 125,
                    delivery_count: 5,
                    state: share_batch_state::ARCHIVING,
                }],
            }),
        ),
        (
            ApiKey::READ_SHARE_STATE,
            Response::ReadShareState(ReadShareStateResponse {
                error: ErrorCode::NOT_LEADER,
                leader_hint: Some(LeaderHint { leader: 3, term: 4 }),
                ..ReadShareStateResponse::default()
            }),
        ),
        (
            ApiKey::WRITE_SHARE_STATE,
            Response::Outcome(OutcomeResponse { error: ErrorCode::FENCED_STATE_EPOCH, leader_hint: None }),
        ),
    ]
}

/// A metrics answer with every array and every optional filled but the
/// one nodes alone read.
pub fn metrics() -> DescribeMetricsResponse {
    DescribeMetricsResponse {
        error: ErrorCode::NONE,
        node_id: 3,
        version: "0.1.0".into(),
        uptime_ms: 60_000,
        metadata_group: 1,
        coordinator_group: 2,
        connections: 12,
        client_in_bytes: 1 << 30,
        client_out_bytes: 2 << 30,
        peer_in_bytes: 7,
        peer_out_bytes: 8,
        commit_latency: vec![0, 5, 9, 1],
        host: HostMetrics {
            cpu_permille: Some(250),
            memory_bytes: Some(1 << 28),
            memory_limit_bytes: None,
            disk_free_bytes: Some(1 << 40),
            disk_total_bytes: Some(4 << 40),
        },
        partitions: vec![PartitionMetrics {
            group: 1 << 40,
            resource_id: 7,
            partition: 2,
            leader: true,
            term: 4,
            high_watermark: 100,
            last_stable: 98,
            log_start: 0,
            log_end: 101,
            size_bytes: 4096,
            produce_bytes: 3000,
            produce_records: 30,
            fetch_bytes: 9000,
            replicas: vec![ReplicaProgress { node_id: 1, log_end: 101 }, ReplicaProgress { node_id: 2, log_end: 90 }],
            // Tag 4 (ADR 0122).
            oldest_timestamp_ms: Some(1_763_000_000_000),
            open_transactions: 1,
        }],
        queues: vec![QueueMetrics {
            resource_id: 8,
            ready: 5,
            in_flight: 2,
            in_open_txns: 1,
            delivered: 40,
            acked: 38,
            consumers: vec![
                ConsumerMetrics {
                    subscription_id: 1,
                    peer: "10.0.0.7:51234".into(),
                    in_flight: 2,
                    credit: 8,
                    state: ConsumerState::Active,
                    // Tag 5 (ADR 0122).
                    in_flight_bytes: 2048,
                },
                ConsumerMetrics {
                    subscription_id: 2,
                    peer: "10.0.0.9:40100".into(),
                    in_flight: 0,
                    credit: 8,
                    state: ConsumerState::Standby,
                    in_flight_bytes: 0,
                },
            ],
            // Tag 3 (ADR 0120): two at level 0, one at 1, one at 2, one
            // not read yet.
            ready_by_level: vec![2, 1, 1],
            ready_level_unread: 1,
        }],
        groups: vec![GroupMetrics {
            tenant: DEFAULT_TENANT.into(),
            group_id: "billing".into(),
            epoch: 5,
            members: vec![GroupMemberMetrics {
                member_id: "m1".into(),
                owned: vec![TxnResource { resource_id: 7, partitions: vec![0, 2] }],
            }],
            offsets: vec![CommittedOffset { resource_id: 7, partition: 0, offset: 42 }],
            // Tag 8, which the SDKs skip as unknown, is written only for
            // a kind of Kafka's.
            kind: GroupKind::Native,
        }],
        // Between nodes only: the SDKs need not know the tags (ADR 0100,
        // ADR 0117).
        removed_through: None,
        responsive: Vec::new(),
        // Tag 6 (ADR 0122).
        disk: Some(DiskMetrics { free_limit_bytes: 1 << 30, low: true }),
        // Tag 7: a partition the node leads, and one it led before, which
        // holds nothing and still says what was counted there.
        shares: vec![
            ShareMetrics {
                tenant: DEFAULT_TENANT.into(),
                group_id: "pipe".into(),
                resource_id: 7,
                partition: 2,
                in_flight: 12,
                archived: 1 << 33,
                dead_letters: 5,
                dead_letters_failed: 1,
            },
            ShareMetrics {
                tenant: "shop".into(),
                group_id: "pipe".into(),
                resource_id: 9,
                partition: 0,
                in_flight: 0,
                archived: 3,
                dead_letters: 0,
                dead_letters_failed: 0,
            },
        ],
        shares_left_out: 4,
    }
}

/// Pushes: a delivery, a subscription that ended, and one that became its
/// queue's single active consumer.
pub fn pushes() -> Vec<DeliverPush> {
    vec![
        DeliverPush {
            subscription_id: 3,
            error: ErrorCode::NONE,
            batch: Bytes::from_static(b"a batch as stored"),
            deliveries: vec![
                DeliveredOffset { offset: 40, delivery_count: 1 },
                DeliveredOffset { offset: 42, delivery_count: 3 },
            ],
            leader_hint: None,
        },
        DeliverPush {
            subscription_id: 3,
            error: ErrorCode::NOT_LEADER,
            batch: Bytes::new(),
            deliveries: vec![],
            leader_hint: Some(LeaderHint { leader: 1, term: 7 }),
        },
        DeliverPush::activated(4),
    ]
}
