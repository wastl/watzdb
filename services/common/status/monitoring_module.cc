#include "services/common/status/monitoring_module.h"
#include <ctemplate/template.h>
#include "templates/monitoring.h"
#include "services/common/system_info.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"

namespace watzdb {

std::string MonitoringStatusModule::GetModuleName() const { return "Monitoring"; }
std::string MonitoringStatusModule::GetModuleId() const { return "monitoring"; }

std::string MonitoringStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("monitoring", templates::monitoring, templates::monitoring_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("monitoring_dict");
    auto& sys = SystemInfo::Get();

    int prom_port = sys.GetPrometheusPort();
    if (prom_port > 0) {
        std::string prom_base = absl::StrFormat("http://localhost:%d", prom_port);
        dict.SetValue("PROM_URL", prom_base + "/metrics");
        dict.ShowSection("HAS_PROM");
        // Build simple Prometheus graph URLs for the last hour
        auto add = [&](const std::string& section, const std::string& expr) {
            auto* e = dict.AddSectionDictionary(section);
            e->SetValue("SRC", prom_base + "/graph?g0.expr=" + expr + "&g0.range_input=1h&g0.tab=0");
        };
        add("RPC_IN", "sum(increase(watzdb_rpc_total{incoming=\"true\"}[1h]))");
        add("RPC_OUT", "sum(increase(watzdb_rpc_total{incoming=\"false\"}[1h]))");
        add("RPC_ERR", "sum(increase(watzdb_rpc_errors_total[1h]))");
        add("MEM", "process_resident_memory_bytes");
        add("CPU", "rate(process_cpu_seconds_total[1m])");
        add("DISK", "node_filesystem_size_bytes - node_filesystem_free_bytes");
    } else {
        dict.ShowSection("NO_PROM");
    }

    std::string output;
    bool ok = ctemplate::ExpandTemplate("monitoring", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand monitoring template";
    return output;
}

} // namespace watzdb
