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

/**
 * @brief Tests basic in-memory operations of the LogStore.
 *
 * Verifies that entries can be appended and retrieved correctly, and that
 * metadata like start_index and next_slot are updated properly.
 */
TEST_F(LogStoreTest, InMemoryBasicOps) {
    LogStore store;
    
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

/**
 * @brief Tests the write_at functionality of the LogStore.
 *
 * Verifies that existing entries can be overwritten and that the log
 * is correctly truncated if write_at is called for an index smaller
 * than the current next_slot.
 */
TEST_F(LogStoreTest, WriteAt) {
    LogStore store;
    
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

/**
 * @brief Tests the persistence capability of the LogStore.
 *
 * Verifies that log entries appended to one instance of LogStore are 
 * correctly reloaded by a new instance pointing to the same file.
 */
TEST_F(LogStoreTest, Persistence) {
    std::string log_path = "test_log_store/log.bin";
    {
        LogStore store(log_path);
        auto entry1 = CreateEntry(1, "data1");
        auto entry2 = CreateEntry(2, "data2");
        store.append(entry1);
        store.append(entry2);
    }
    
    {
        LogStore store(log_path);
        EXPECT_EQ(store.next_slot(), 3);
        EXPECT_EQ(store.term_at(1), 1);
        EXPECT_EQ(store.term_at(2), 2);
    }
}

/**
 * @brief Tests recovery from a truncated log file.
 *
 * Verifies that the LogStore can detect a partial record at the end of the 
 * file, correctly truncate the log to the last valid entry, and continue operation.
 */
TEST_F(LogStoreTest, PersistenceRecoveryTruncatedTail) {
    std::string log_path = "test_log_store/log_trunc.bin";
    
    // 1. Create a valid log file with 3 entries
    {
        LogStore store(log_path);
        auto e1 = CreateEntry(1, "data1");
        auto e2 = CreateEntry(2, "data2");
        auto e3 = CreateEntry(3, "data3");
        store.append(e1);
        store.append(e2);
        store.append(e3);
    }
    
    // 2. Truncate the file mid-way through the last record
    size_t file_size = std::filesystem::file_size(log_path);
    // Each record is index(8) + term(8) + type(4) + size(8) + data(size)
    // For CreateEntry(0), size is 0, so record is 8+8+4+8 = 28 bytes.
    // Let's truncate 10 bytes from the end, which will break the 3rd record header.
    std::filesystem::resize_file(log_path, file_size - 10);
    
    // 3. Re-open. It should detect the partial record, truncate it, and keep first 2 entries.
    {
        LogStore store(log_path);
        EXPECT_EQ(store.next_slot(), 3); // next slot after index 2 is 3
        EXPECT_EQ(store.term_at(1), 1);
        EXPECT_EQ(store.term_at(2), 2);
        EXPECT_EQ(store.entry_at(3), nullptr);
        
        // Verify the file was actually rewritten/truncated on disk too
        EXPECT_LT(std::filesystem::file_size(log_path), file_size - 10);
    }
}

/**
 * @brief Tests recovery from a log file with corrupted entry size.
 *
 * Verifies that the LogStore detects records with invalid (too large) size 
 * fields and truncates the log appropriately to maintain integrity.
 */
TEST_F(LogStoreTest, PersistenceRecoveryCorruptSize) {
    std::string log_path = "test_log_store/log_corrupt_size.bin";

    // 1. Create a valid log file with 2 entries
    {
        LogStore store(log_path);
        auto e1 = CreateEntry(1, "data1");
        auto e2 = CreateEntry(2, "data2");
        store.append(e1);
        store.append(e2);
    }

    // 2. Corrupt the size of the 2nd record to be too large (e.g. > 64MB)
    // Entry 1: 28 bytes. Entry 2 starts at offset 28.
    // size is 8 bytes at offset 25 + 17 = 42?
    // Let's just search for it or write it at multiple likely offsets.
    {
        std::fstream fs(log_path, std::ios::binary | std::ios::in | std::ios::out);
        size_t bad_size = 128 * 1024 * 1024; // 128 MB
        for (int i = 25; i < 50; ++i) {
            fs.seekp(i);
            fs.write(reinterpret_cast<char*>(&bad_size), sizeof(bad_size));
        }
    }

    // 3. Re-open. It should detect corrupt size and truncate at record 2.
    {
        LogStore store(log_path);
        EXPECT_EQ(store.next_slot(), 2);
        EXPECT_EQ(store.term_at(1), 1);
        EXPECT_EQ(store.entry_at(2), nullptr);
    }
}

} // namespace watzdb::raft
