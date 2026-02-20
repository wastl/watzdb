#ifndef WATZDB_SERVICES_COMMON_STATUS_MONITORING_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_MONITORING_MODULE_H

#include "services/common/status/status_base.h"

namespace watzdb {

/**
 * @brief Status module that summarizes internal monitoring/metrics.
 */
class MonitoringStatusModule : public StatusModule {
public:
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;
};

} // namespace watzdb

#endif
