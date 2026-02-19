#ifndef WATZDB_SERVICES_WATZLET_WATZLET_STATUS_MODULE_H
#define WATZDB_SERVICES_WATZLET_WATZLET_STATUS_MODULE_H

#include "services/common/status/status_base.h"
#include "services/watzlet/watzlet_service.h"

namespace watzdb {

class WatzletStatusModule : public StatusModule {
public:
    WatzletStatusModule(WatzletServiceImpl* service);
    
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;
    std::string GetJson() override;

private:
    WatzletServiceImpl* service_;
};

} // namespace watzdb

#endif // WATZDB_SERVICES_WATZLET_WATZLET_STATUS_MODULE_H
