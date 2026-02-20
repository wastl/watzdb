#ifndef WATZDB_SERVICES_COMMON_STATUS_RAFT_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_RAFT_MODULE_H

#include "services/common/status/status_base.h"
#include "services/common/raft/raft_status.h"

namespace watzdb {

/**
 * @brief Status module for displaying Raft consensus status.
 */
class RaftStatusModule : public StatusModule {
public:
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;
};

} // namespace watzdb

#endif
