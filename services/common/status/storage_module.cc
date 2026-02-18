#include "services/common/status/storage_module.h"
#include <ctemplate/template.h>
#include "templates/storage.h"
#include "services/common/system_info.h"
#include "absl/strings/str_format.h"
#include "absl/log/log.h"

namespace watzdb {

std::string StorageStatusModule::GetModuleName() const { return "Storage"; }
std::string StorageStatusModule::GetModuleId() const { return "storage"; }

static void AddPath(ctemplate::TemplateDictionary& dict, const std::string& label, const SystemInfo::StorageStats& s, const std::string& link = "") {
    if (s.path.empty()) return;
    auto* item = dict.AddSectionDictionary("ITEMS");
    item->SetValue("LABEL", label);
    item->SetValue("PATH", s.path);
    if (!link.empty()) {
        item->SetValue("LINK", link);
        item->ShowSection("HAS_LINK");
    } else {
        item->ShowSection("NO_LINK");
    }
    item->SetValue("SIZE_MB", std::to_string((uint64_t)(s.size_bytes / 1024 / 1024)));
    item->SetValue("FILES", std::to_string(s.file_count));
    if (s.read_iops > 0 || s.write_iops > 0) {
        item->ShowSection("HAS_IOPS");
        item->SetFormattedValue("READ_IOPS", "%.1f", s.read_iops);
        item->SetFormattedValue("WRITE_IOPS", "%.1f", s.write_iops);
    } else {
        item->ShowSection("NO_IOPS");
    }
}

std::string StorageStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("storage", templates::storage, templates::storage_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("storage_dict");
    auto& sys = SystemInfo::Get();

    auto log_stats = sys.GetStorageStats(sys.GetLogFile());
    auto raft_stats = sys.GetStorageStats(sys.GetRaftLogPath());
    auto db_stats = sys.GetStorageStats(sys.GetDbPath());

    AddPath(dict, "Log files", log_stats, "/log");
    if (!raft_stats.path.empty()) AddPath(dict, "RAFT logs", raft_stats);
    if (!db_stats.path.empty()) AddPath(dict, "RocksDB", db_stats);

    std::string output;
    bool ok = ctemplate::ExpandTemplate("storage", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand storage template";
    return output;
}

} // namespace watzdb
