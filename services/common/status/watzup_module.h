#ifndef WATZDB_SERVICES_COMMON_STATUS_WATZUP_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_WATZUP_MODULE_H

#include "services/common/status/status_base.h"

namespace watzdb {

class WatzupStatusModule : public StatusModule {
public:
    WatzupStatusModule(const std::string& cluster_id, const std::string& wm_url);
    
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;

private:
    std::string cluster_id_;
    std::string wm_url_;
};

} // namespace watzdb

#endif
