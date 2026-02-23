#include "services/watzlet/watzlet_status_module.h"
#include <ctemplate/template.h>
#include "templates/watzlet_info.h"
#include "absl/log/log.h"
#include "absl/strings/str_format.h"

namespace watzdb {

WatzletStatusModule::WatzletStatusModule(WatzletServiceImpl* service) : service_(service) {}

std::string WatzletStatusModule::GetModuleName() const { return "Watzlet"; }
std::string WatzletStatusModule::GetModuleId() const { return "watzlet"; }

std::string WatzletStatusModule::GetHtml() {
    ctemplate::StringToTemplateCache("watzlet", templates::watzlet_info, templates::watzlet_info_size, ctemplate::DO_NOT_STRIP);
    ctemplate::TemplateDictionary dict("watzlet_dict");

    dict.SetValue("DATA_ROLE", service_->GetRole() == WatzletConfig::WITNESS ? "Witness" : "Replica");
    dict.SetValue("RAFT_ROLE", service_->IsLeader() ? "Leader" : "Follower");
    dict.SetValue("SHARD_ID", std::to_string(service_->GetShardId()));

    uint64_t num_keys = 0;
    std::string keys_val;
    if (service_->GetDb() && service_->GetDb()->GetProperty("rocksdb.estimate-num-keys", &keys_val)) {
        num_keys = std::stoull(keys_val);
    }
    dict.SetValue("NUM_KEYS", std::to_string(num_keys));

    std::string live_size_val;
    if (service_->GetDb() && service_->GetDb()->GetProperty("rocksdb.total-sst-files-size", &live_size_val)) {
        dict.SetValue("DB_SIZE", live_size_val + " bytes");
    } else {
        dict.SetValue("DB_SIZE", service_->GetRole() == WatzletConfig::WITNESS ? "N/A (Witness)" : "Unknown");
    }

    dict.SetValue("DB_PATH", service_->GetDbPath());

    std::string stats;
    if (service_->GetDb()) {
        service_->GetDb()->GetProperty("rocksdb.stats", &stats);
    } else {
        stats = "RocksDB not initialized for witness node.";
    }
    dict.SetValue("ROCKSDB_STATS", stats);

    std::string output;
    bool ok = ctemplate::ExpandTemplate("watzlet", ctemplate::DO_NOT_STRIP, &dict, &output);
    if (!ok) LOG(ERROR) << "Failed to expand watzlet template";
    return output;
}

std::string WatzletStatusModule::GetJson() {
    uint64_t num_keys = 0;
    std::string keys_val;
    if (service_->GetDb() && service_->GetDb()->GetProperty("rocksdb.estimate-num-keys", &keys_val)) {
        num_keys = std::stoull(keys_val);
    }

    std::string live_size_val;
    uint64_t db_size = 0;
    if (service_->GetDb() && service_->GetDb()->GetProperty("rocksdb.total-sst-files-size", &live_size_val)) {
        db_size = std::stoull(live_size_val);
    }

    return absl::StrFormat(
        R"({"shard_id":%d, "watzlet_index":%d, "role":"%s", "is_leader":%s, "num_keys":%llu, "db_size":%llu, "db_path":"%s"})",
        service_->GetShardId(),
        service_->GetWatzletIndex(),
        service_->GetRole() == WatzletConfig::WITNESS ? "WITNESS" : "REPLICA",
        service_->IsLeader() ? "true" : "false",
        (unsigned long long)num_keys,
        (unsigned long long)db_size,
        service_->GetDbPath());
}

} // namespace watzdb
