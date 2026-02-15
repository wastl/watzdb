#ifndef WATZDB_SERVICES_COMMON_STATUS_CLUSTER_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_CLUSTER_MODULE_H

#include "services/common/status/status_base.h"

namespace watzdb {

class WatzmannServiceImpl;

class ClusterStatusModule : public StatusModule {
public:
    ClusterStatusModule(WatzmannServiceImpl* service);
    
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;
    std::string GetJson() override;

private:
    WatzmannServiceImpl* service_;
};

} // namespace watzdb

#endif
