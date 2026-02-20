#ifndef WATZDB_SERVICES_COMMON_STATUS_SYSTEM_MODULE_H
#define WATZDB_SERVICES_COMMON_STATUS_SYSTEM_MODULE_H

#include "services/common/status/status_base.h"
#include <google/protobuf/message.h>

namespace watzdb {

/**
 * @brief Status module for displaying system information and configuration.
 */
class SystemStatusModule : public StatusModule {
public:
    /**
     * @brief Constructor for SystemStatusModule.
     * @param config The protobuf configuration message for the service.
     */
    SystemStatusModule(const google::protobuf::Message& config);
    
    std::string GetModuleName() const override;
    std::string GetModuleId() const override;
    std::string GetHtml() override;

private:
    const google::protobuf::Message& config_;
};

} // namespace watzdb

#endif
