#ifndef WATZDB_SERVICES_COMMON_STATUS_THREADS_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_THREADS_MODULE_H

#include "services/common/status/status_base.h"

namespace watzdb {

/**
 * @brief Status module that displays information about running threads.
 */
class ThreadsStatusModule : public StatusModule {
public:
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_COMMON_STATUS_THREADS_MODULE_H
