# WatzDB Test Infrastructure

This directory contains the automated test suite for WatzDB, including integration and unit tests.

## Naming Convention

- **Integration Tests**: `tests/integration/<component>_<scenario>_integration_test.cc`
  - Purpose: End-to-end or multi-component verification.
  - Examples: `watzup_basic_integration_test.cc`, `table_isolation_integration_test.cc`.
- **Unit Tests**: `tests/<component>/<feature>_unit_test.cc`
  - Purpose: Component-level logic verification.
  - Examples: `watzlet_core_unit_test.cc`, `watzmann_service_unit_test.cc`.
- **Raft Tests**: `tests/raft/<feature>_raft_test.cc`
  - Purpose: Distributed consensus and replication logic.
  - Examples: `node_raft_test.cc`, `persistence_raft_test.cc`.

## Test Patterns

### Standardized Naming
All new tests should use the following format for test case names:
`TestClass.OperationUnderTest_ExpectedBehavior`
Example: `WatzletTest.CoreOperations_PutAndGet_Success`

### InProcessCluster
Use the `InProcessCluster` helper (defined in `tests/integration/test_utils.h`) for integration tests to avoid duplicated boilerplate for cluster setup.

```cpp
InProcessCluster::ClusterOptions options;
options.num_watzmann = 1;
options.num_shards = 5;
options.use_raft = false; // Disable real RAFT for faster, deterministic tests

auto cluster = std::make_unique<InProcessCluster>(options);
cluster->Start();
```

### Leader Overrides
When `use_raft` is false, you must manually mark nodes as leaders using the test hooks:
```cpp
cluster->GetWatzlet(0, shard_id, index)->GetService()->SetLeaderForTests(true);
```

### Deterministic Keys
Avoid ad-hoc loops to find keys mapping to specific shards. Use deterministic prefixes or the helper functions if available. Note that with 5 shards, "aac" typically hashes to shard 0.

## Stability and Concurrency
To prevent segfaults during teardown:
- Always use `cluster->Stop()` or let the `InProcessCluster` unique_ptr go out of scope.
- The `WatzletServiceImpl` tracks active gRPC reactors and waits for them to finish before destruction.
