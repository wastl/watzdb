#include <gtest/gtest.h>
#include "services/common/raft/log_store.h"
#include <filesystem>

namespace watzdb::raft {

class LogStoreTest : public ::testing::Test {
protected:
    void SetUp() override {
        std::filesystem::remove_all("test_log_store");
        std::filesystem::create_directory("test_log_store");
    }

    void TearDown() override {
        std::filesystem::remove_all("test_log_store");
    }

    nuraft::ptr<nuraft::log_entry> CreateEntry(uint64_t term, const std::string& /*data*/) {
        // Use empty buffer to avoid NuRaft buffer string put issues in unit tests.
        nuraft::ptr<nuraft::buffer> buf = nuraft::buffer::alloc(0);
        return nuraft::cs_new<nuraft::log_entry>(term, buf);
    }
};

TEST_F(LogStoreTest, InMemoryBasicOps) {
    LogStore store(1);
    
    EXPECT_EQ(store.start_index(), 1);
    EXPECT_EQ(store.next_slot(), 1);
    
    auto entry1 = CreateEntry(1, "data1");
    EXPECT_EQ(store.append(entry1), 1);
    EXPECT_EQ(store.next_slot(), 2);
    EXPECT_EQ(store.term_at(1), 1);
    
    auto entry2 = CreateEntry(1, "data2");
    EXPECT_EQ(store.append(entry2), 2);
    EXPECT_EQ(store.next_slot(), 3);
    
    auto retrieved1 = store.entry_at(1);
    ASSERT_NE(retrieved1, nullptr);
    EXPECT_EQ(retrieved1->get_term(), 1);
    
    auto retrieved2 = store.entry_at(2);
    ASSERT_NE(retrieved2, nullptr);
    EXPECT_EQ(retrieved2->get_term(), 1);
    
    auto entries = store.log_entries(1, 3);
    ASSERT_EQ(entries->size(), 2);
}

TEST_F(LogStoreTest, WriteAt) {
    LogStore store(1);
    
    auto entry1 = CreateEntry(1, "data1");
    auto entry2 = CreateEntry(1, "data2");
    auto entry3 = CreateEntry(2, "data3");
    
    store.append(entry1);
    store.append(entry2);
    
    EXPECT_EQ(store.next_slot(), 3);
    
    store.write_at(2, entry3);
    EXPECT_EQ(store.next_slot(), 3);
    EXPECT_EQ(store.term_at(2), 2);
    
    auto entry4 = CreateEntry(2, "data4");
    store.write_at(1, entry4);
    EXPECT_EQ(store.next_slot(), 2);
    EXPECT_EQ(store.term_at(1), 2);
}

TEST_F(LogStoreTest, Persistence) {
    std::string log_path = "test_log_store/log.bin";
    {
        LogStore store(1, log_path);
        auto entry1 = CreateEntry(1, "data1");
        auto entry2 = CreateEntry(2, "data2");
        store.append(entry1);
        store.append(entry2);
    }
    
    {
        LogStore store(1, log_path);
        EXPECT_EQ(store.next_slot(), 3);
        EXPECT_EQ(store.term_at(1), 1);
        EXPECT_EQ(store.term_at(2), 2);
    }
}

} // namespace watzdb::raft
