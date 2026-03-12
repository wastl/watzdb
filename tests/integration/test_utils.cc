#include "test_utils.h"
#include <chrono>

namespace watzdb {

InProcessCluster::InProcessCluster(const ClusterOptions& options) {
    global_config_.set_prefix_len(options.prefix_len);
    next_port_ = options.base_port;
    AddCluster(options);
}

InProcessCluster::~InProcessCluster() {
    Stop();
}

void InProcessCluster::AddCluster(const ClusterOptions& options) {
    int cluster_idx = global_config_.clusters_size();
    auto* cluster_cfg = global_config_.add_clusters();

    InternalCluster ic;
    ic.options = options;

    for (int i = 0; i < options.num_watzmann; ++i) {
        auto* wm = cluster_cfg->add_watzmann();
        wm->mutable_rpc()->set_port(next_port_++);
        wm->mutable_web()->set_port(next_port_++);
        wm->set_hostname("127.0.0.1");
        if (options.use_raft) {
            wm->mutable_raft()->set_raft_endpoint("127.0.0.1:" + std::to_string(next_port_++));
        }
    }

    for (int s = 0; s < options.num_shards; ++s) {
        auto* shard = cluster_cfg->add_shards();
        for (int i = 0; i < options.watzlets_per_shard; ++i) {
            auto* wl = shard->add_watzlet();
            wl->mutable_rpc()->set_port(next_port_++);
            wl->mutable_web()->set_port(next_port_++);
            wl->set_hostname("127.0.0.1");
            if (options.use_raft) {
                wl->mutable_raft()->set_raft_endpoint("127.0.0.1:" + std::to_string(next_port_++));
            }
            wl->set_db_path(options.base_dir + "/c" + std::to_string(cluster_idx) + "_s" + std::to_string(s) + "_i" + std::to_string(i));
        }
    }

    for (int i = 0; i < options.num_watzup; ++i) {
        auto* wz = cluster_cfg->add_watzup();
        wz->mutable_rpc()->set_port(next_port_++);
        wz->mutable_web()->set_port(next_port_++);
        wz->set_hostname("127.0.0.1");
    }
    
    clusters_.push_back(std::move(ic));
}

void InProcessCluster::Start() {
    std::string base_dir = clusters_[0].options.base_dir;
    std::filesystem::remove_all(base_dir);
    std::filesystem::create_directories(base_dir);

    for (int c = 0; c < clusters_.size(); ++c) {
        auto& ic = clusters_[c];
        const auto& cluster_cfg = global_config_.clusters(c);

        for (int i = 0; i < ic.options.num_watzmann; ++i) {
            auto server = std::make_unique<WatzmannServer>(cluster_cfg.watzmann(i), global_config_);
            if (server->Initialize().ok()) {
                server_threads_.emplace_back([s = server.get()]() { s->Run(); });
                ic.watzmann_servers.push_back(std::move(server));
            }
        }

        ic.watzlet_servers.resize(ic.options.num_shards);
        for (int s = 0; s < ic.options.num_shards; ++s) {
            for (int i = 0; i < ic.options.watzlets_per_shard; ++i) {
                auto server = std::make_unique<WatzletServer>(cluster_cfg.shards(s).watzlet(i), global_config_);
                if (server->Initialize().ok()) {
                    server_threads_.emplace_back([s = server.get()]() { s->Run(); });
                    ic.watzlet_servers[s].push_back(std::move(server));
                }
            }
        }

        for (int i = 0; i < ic.options.num_watzup; ++i) {
            auto server = std::make_unique<WatzupServer>(cluster_cfg.watzup(i), global_config_);
            if (server->Initialize().ok()) {
                server_threads_.emplace_back([s = server.get()]() { s->Run(); });
                ic.watzup_servers.push_back(std::move(server));
            }
        }
    }

    std::this_thread::sleep_for(std::chrono::seconds(2));
}

void InProcessCluster::Stop() {
    for (auto& ic : clusters_) {
        for (auto& s : ic.watzmann_servers) s->Stop();
        for (auto& shard : ic.watzlet_servers) {
            for (auto& s : shard) s->Stop();
        }
        for (auto& s : ic.watzup_servers) s->Stop();
    }

    for (auto& t : server_threads_) {
        if (t.joinable()) t.join();
    }
    server_threads_.clear();
    for (auto& ic : clusters_) {
        ic.watzmann_servers.clear();
        ic.watzlet_servers.clear();
        ic.watzup_servers.clear();
    }

    if (!clusters_.empty()) {
        std::filesystem::remove_all(clusters_[0].options.base_dir);
    }
}

std::string InProcessCluster::GetWatzmannAddress(int cluster_idx, int index) const {
    return "127.0.0.1:" + std::to_string(global_config_.clusters(cluster_idx).watzmann(index).rpc().port());
}

std::string InProcessCluster::GetWatzupAddress(int cluster_idx, int index) const {
    return "127.0.0.1:" + std::to_string(global_config_.clusters(cluster_idx).watzup(index).rpc().port());
}

std::string InProcessCluster::GetWatzletAddress(int cluster_idx, int shard_id, int index) const {
    return "127.0.0.1:" + std::to_string(global_config_.clusters(cluster_idx).shards(shard_id).watzlet(index).rpc().port());
}

} // namespace watzdb
