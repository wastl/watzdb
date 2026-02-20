#ifndef WATZDB_SERVICES_COMMON_STATUS_LOG_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_LOG_MODULE_H

#include "services/common/status/status_base.h"

namespace watzdb {

/**
 * @brief Status module to view recent log lines with simple paging.
 */
class LogStatusModule : public StatusModule {
public:
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;
    /** @brief Handle query parameters for paging. */
    void HandleRequest(const httplib::Request& req) override;

private:
    // Paging state derived from query params on each request
    // page = 0 means newest (last) 100 lines; page = 1 next older 100, etc.
    int page_ = 0;
    static constexpr int kPageSize = 100;
};

} // namespace watzdb

#endif
