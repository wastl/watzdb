#include <gtest/gtest.h>
#include "services/common/raft/state_machine.h"
#include <prometheus/registry.h>

namespace watzdb::raft {

class StateMachineTest : public ::testing::Test {
protected:
    std::shared_ptr<prometheus::Registry> registry = std::make_shared<prometheus::Registry>();
};

/**
 * @brief Verifies that basic state machine operations like commit index and snapshot access work as expected.
 */
TEST_F(StateMachineTest, BasicOps) {
    StateMachine sm(nullptr, registry, "test_sm");
    
    EXPECT_EQ(sm.last_commit_index(), 0);
    EXPECT_EQ(sm.last_snapshot(), nullptr);
}

/**
 * @brief Verifies that the state machine correctly handles Raft role changes.
 */
TEST_F(StateMachineTest, RoleChange) {
    StateMachine sm(nullptr, registry, "test_sm");
    
    sm.on_role_change(nuraft::srv_role::leader);
    sm.on_role_change(nuraft::srv_role::follower);
}

} // namespace watzdb::raft
