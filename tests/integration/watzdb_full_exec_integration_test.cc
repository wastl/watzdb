#include <gtest/gtest.h>
#include <unistd.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <vector>
#include <string>
#include <filesystem>
#include <fstream>
#include <chrono>
#include <thread>
#include <signal.h>
#include <sys/prctl.h>
#include <grpcpp/grpcpp.h>
#include "absl/log/log.h"
#include "watzup.grpc.pb.h"

namespace watzdb {

class WatzdbClient {
public:
    WatzdbClient(const std::vector<std::string>& watzup_addresses) {
        if (watzup_addresses.empty()) return;
        
        std::string target;
        if (watzup_addresses.size() > 1) {
            target = "ipv4:";
            for (size_t i = 0; i < watzup_addresses.size(); ++i) {
                if (i > 0) target += ",";
                std::string addr = watzup_addresses[i];
                if (addr.find("localhost") == 0) addr.replace(0, 9, "127.0.0.1");
                target += addr;
            }
        } else {
            target = watzup_addresses[0];
            if (target.find("localhost") == 0) target.replace(0, 9, "127.0.0.1");
        }
        
        LOG(INFO) << "Client connecting to: " << target;
        grpc::ChannelArguments args;
        args.SetLoadBalancingPolicyName("round_robin");
        auto channel = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), args);
        stub_ = WatzupProxy::NewStub(channel);
    }

    grpc::Status Put(const std::string& key, const std::string& value) {
        if (!stub_) {
            LOG(ERROR) << "Client: No stub for Put";
            return grpc::Status(grpc::StatusCode::INTERNAL, "No stub");
        }
        WatzupPutRequest req;
        req.set_key(key);
        req.set_value(value);
        WatzupPutResponse resp;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        auto status = stub_->Put(&context, req, &resp);
        if (!status.ok()) {
            LOG(ERROR) << "Client: Put failed for key " << key << ": " << status.error_message();
        }
        return status;
    }

    grpc::Status Get(const std::string& key, std::string* value) {
        if (!stub_) return grpc::Status(grpc::StatusCode::INTERNAL, "No stub");
        WatzupGetRequest req;
        req.set_key(key);
        WatzupGetResponse resp;
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        grpc::Status status = stub_->Get(&context, req, &resp);
        if (status.ok() && resp.status().code() == Status::OK) {
            *value = resp.value();
        }
        return status;
    }

private:
    std::unique_ptr<WatzupProxy::Stub> stub_;
};

class ExecClusterTest : public ::testing::Test {
protected:
    void SetUp() override {
        test_dir = "/tmp/exec_cluster_test_" + std::to_string(getpid());
        std::filesystem::create_directories(test_dir);
        
        char cwd[PATH_MAX];
        if (getcwd(cwd, sizeof(cwd)) != NULL) {
            std::string current_dir(cwd);
            if (current_dir.find("cmake-build-debug") != std::string::npos ||
                current_dir.find("cmake-build-release") != std::string::npos) {
                build_dir = current_dir;
            } else {
                build_dir = current_dir + "/cmake-build-debug";
                if (!std::filesystem::exists(build_dir + "/watzmann")) {
                    build_dir = current_dir + "/cmake-build-release";
                }
            }
        }
        std::cout << "Test dir: " << test_dir << std::endl;
        std::cout << "Build dir: " << build_dir << std::endl;
    }

    void TearDown() override {
        for (pid_t pid : pids) {
            kill(pid, SIGKILL);
            int status;
            waitpid(pid, &status, 0);
        }
        // std::filesystem::remove_all(test_dir);
    }

    pid_t StartProcess(const std::string& binary, const std::vector<std::string>& args) {
        pid_t pid = fork();
        if (pid == 0) {
            std::string log_out = test_dir + "/" + binary + "_" + std::to_string(getpid()) + ".stdout";
            std::string log_err = test_dir + "/" + binary + "_" + std::to_string(getpid()) + ".stderr";
            int fd_out = open(log_out.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
            int fd_err = open(log_err.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd_out < 0 || fd_err < 0) {
                perror("open logs");
                exit(1);
            }
            dup2(fd_out, STDOUT_FILENO);
            dup2(fd_err, STDERR_FILENO);
            close(fd_out);
            close(fd_err);

            std::vector<char*> c_args;
            std::string full_path = build_dir + "/" + binary;
            c_args.push_back(const_cast<char*>(full_path.c_str()));
            for (const auto& arg : args) {
                c_args.push_back(const_cast<char*>(arg.c_str()));
            }
            c_args.push_back(nullptr);
            execv(full_path.c_str(), c_args.data());
            perror("execv");
            exit(1);
        }
        pids.push_back(pid);
        return pid;
    }

    std::string test_dir;
    std::string build_dir;
    std::string project_root;
    std::vector<pid_t> pids;
};

/**
 * @brief Integration test that executes Watzmann, Watzlet, and Watzup as separate processes.
 *
 * This test verifies the end-to-end functionality of a complete WatzDB cluster
 * by spawning actual binary processes, configuring them via a generated textproto,
 * and performing Put/Get operations using a C++ client.
 */
TEST_F(ExecClusterTest, FullClusterExec) {
    // Create a global config
    std::string config_path = test_dir + "/global_config.textproto";
    std::ofstream config_file(config_path);
    config_file << "prefix_len: 3\n";
    config_file << "clusters {\n";
    config_file << "  cluster_id: 0\n";
    for (int i = 0; i < 3; ++i) {
        config_file << "  watzmann { rpc { port: " << (50161 + i) << " } web { port: " << (8161 + i) << " } prometheus { port: " << (9161 + i) << " } raft { raft_endpoint: '127.0.0.1:" << (6161 + i) << "' } }\n";
    }
    for (int i = 0; i < 5; ++i) {
        config_file << "  watzlet { rpc { port: " << (50151 + i) << " } web { port: " << (8251 + i) << " } prometheus { port: " << (9251 + i) << " } db_path: '" << test_dir << "/watzlet_db_" << i << "' raft { raft_endpoint: '127.0.0.1:" << (6251 + i) << "' } heartbeat_interval_sec: 1 }\n";
    }
    for (int i = 0; i < 1; ++i) {
        config_file << "  watzup { rpc { port: 50171 } web { port: 8110 } prometheus { port: 9110 } heartbeat_interval_sec: 1 }\n";
    }
    config_file << "}\n";
    config_file.close();

    // 1. Start 3 Watzmann instances (Cluster 0)
    for (int i = 0; i < 3; ++i) {
        std::string log_dir = test_dir + "/wm_" + std::to_string(i);
        std::filesystem::create_directories(log_dir);
        
        StartProcess("watzmann", {
            "--config=" + config_path,
            "--server_id=" + std::to_string(i), // task_idx
            "--log_dir=" + log_dir
        });
    }

    // Give some time for Watzmann to elect a leader
    std::this_thread::sleep_for(std::chrono::seconds(15));

    // 2. Start 5 Watzlets
    for (int i = 0; i < 5; ++i) {
        std::string log_dir = test_dir + "/watzlet_log_" + std::to_string(i);
        std::filesystem::create_directories(log_dir);

        StartProcess("watzlet", {
            "--config=" + config_path,
            "--shard_id=" + std::to_string(i),
            "--log_dir=" + log_dir
        });
    }

    // 3. Start Watzup
    std::string log_dir_watzup = test_dir + "/watzup_log";
    std::filesystem::create_directories(log_dir_watzup);

    StartProcess("watzup", {
        "--config=" + config_path,
        "--watzup_id=0",
        "--log_dir=" + log_dir_watzup
    });

    std::this_thread::sleep_for(std::chrono::seconds(15));

    // 4. Access with Client
    WatzdbClient client({"127.0.0.1:50171"});
    
    std::string key = "aaa_test_key"; // maps to some shard
    std::string value = "test_value";

    grpc::Status status;
    std::string got_value;
    
    // Retry for up to 60 seconds
    auto start_time = std::chrono::steady_clock::now();
    bool success = false;
    while (std::chrono::steady_clock::now() - start_time < std::chrono::seconds(60)) {
        status = client.Put(key, value);
        if (status.ok()) {
            status = client.Get(key, &got_value);
            if (status.ok() && got_value == value) {
                success = true;
                break;
            }
        }
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    EXPECT_TRUE(success) << "Cluster access failed after 60s. Last status: " << status.error_message() << " Got value: '" << got_value << "'";
}

} // namespace watzdb
