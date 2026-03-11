#include <gtest/gtest.h>
#include "services/common/raft/state_manager.h"

namespace watzdb::raft {

/**
 * @brief Tests basic functionality of the StateManager.
 *
 * Verifies that the server ID is correctly tracked and that the initial
 * log store and cluster configuration are loaded as expected.
 */
TEST(StateManagerTest, BasicOps) {
    StateManager smgr(1, "localhost:1234");
    
    EXPECT_EQ(smgr.server_id(), 1);
    
    auto log_store = smgr.load_log_store();
    EXPECT_NE(log_store, nullptr);
    
    auto config = smgr.load_config();
    ASSERT_NE(config, nullptr);
    EXPECT_EQ(config->get_servers().size(), 1);
    EXPECT_EQ((*config->get_servers().begin())->get_id(), 1);
    EXPECT_EQ((*config->get_servers().begin())->get_endpoint(), "localhost:1234");
}

/**
 * @brief Tests saving and loading cluster configuration and server state.
 *
 * Verifies that the StateManager correctly persists and retrieves cluster 
 * configuration changes and internal Raft state (term and voting info).
 */
TEST(StateManagerTest, SaveConfigAndState) {
    StateManager smgr(1, "localhost:1234");
    
    nuraft::cluster_config config;
    config.get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(1, "addr1"));
    config.get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(2, "addr2"));
    
    smgr.save_config(config);
    auto loaded_config = smgr.load_config();
    EXPECT_EQ(loaded_config->get_servers().size(), 2);
    
    nuraft::srv_state state;
    state.set_term(10);
    state.set_voted_for(2);
    
    smgr.save_state(state);
    auto loaded_state = smgr.read_state();
    ASSERT_NE(loaded_state, nullptr);
    EXPECT_EQ(loaded_state->get_term(), 10);
    EXPECT_EQ(loaded_state->get_voted_for(), 2);
}

} // namespace watzdb::raft
