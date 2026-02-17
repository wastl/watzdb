#ifndef WATZDB_TESTS_STATUS_STATUS_TEST_H
#define WATZDB_TESTS_STATUS_STATUS_TEST_H

#include <gtest/gtest.h>
#include <httplib.h>
#include "services/common/status/status_base.h"
#include "config.pb.h"

namespace watzdb {

class StatusTestBase : public ::testing::Test {
protected:
    void SetUp() override {
        config_.set_port(0); // Random port
        config_.set_num_threads(2);
    }

    WebConfig config_;
};

} // namespace watzdb

#endif
