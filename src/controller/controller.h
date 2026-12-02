/**
 * Controller process.
 *
 * Owns the cluster's partition table and serves BrokerRegister,
 * BrokerHeartbeat, and AlterIsr requests from brokers, as well as Metadata
 * requests from anyone.
 *
 * Controller never calls to a broker, since brokers pull the table in the
 * heartbeat, meaning live brokers always get changes within one heartbeat
 * interval.
 */
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "common/config.h"
#include "controller/cluster_state.h"
#include "net/listener.h"
#include "net/socket.h"
#include "protocol/messages.h"

namespace tributary {

struct ControllerOptions {
    /**
     * 0 means any free port, -1 means use the port in the config.
     */
    int32_t listen_port = -1;

    /**
     * Time a broker can be silent before being declared dead.
     */
    std::chrono::milliseconds session_timeout{3000};

    /**
     * Where controller.state lives. Defaults to <data_dir>/controller if empty.
     */
    std::string state_dir;
};

class Controller {
   public:
    using Clock = std::chrono::steady_clock;

    Controller(ClusterConfig config, ControllerOptions = {});
    /**
     * Stop(), then joins any still running threads
     */
    ~Controller();

    Controller(const Controller&) = delete;
    Controller& operator=(const Controller&) = delete;

    /**
     * Loads the saved table, if any, starts listening, and starts the session
     * thread.
     *
     * Returns false with a message in *error if the state file exists but is
     * unreadable/malformed, or if the port cannot be bound.
     */
    bool Start(std::string* error);

    /**
     * Accepts and serves connections until Stop() is called, then waits for
     * every thread to finish. Should be called after a successful Start() call.
     */
    void Run();

    /**
     * Asks Run() to return. Idempotent, thread-safe, non-blocking.
     */
    void Stop();

    uint16_t port() const { return listener_ ? listener_->port() : 0; }

    /**
     * Gets a copy of the partition table. Used for testing and tooling.
     */
    std::vector<LeaderAndIsr> Partitions() const;

    /**
     * Gets the partition table versoin. Used for testing and tooling.
     */
    int64_t version() const;

   private:
    /**
     * Receive/respond to socket requests
     */
    void Serve(Socket socket);

    /**
     * Main session thread. Repeatedly checks for silent brokers and updates
     * partition table as necessary (including new leader elections if
     * necessary)
     */
    void ExpireSessions();

    BrokerRegisterResponse HandleRegister(const BrokerRegisterRequest& request);
    BrokerHeartbeatResponse HandleHeartbeat(
        const BrokerHeartbeatRequest& request);
    AlterIsrResponse HandleAlterIsr(const AlterIsrRequest& request);
    MetadataResponse HandleMetadata(const MetadataRequest& request) const;

    // Logs each change and saves the table. Caller holds mu_.
    void PublishLocked(const std::vector<ClusterState::Change>& changes);

    const ClusterConfig config_;
    const ControllerOptions options_;
    const uint32_t fingerprint_;
    std::string state_path_;

    mutable std::mutex mu_;  // guards state_
    ClusterState state_;

    std::unique_ptr<Listener> listener_;
    std::atomic<bool> stopping_{false};

    std::mutex conn_mu_;
    std::set<Socket*> open_sockets_;
    std::vector<std::thread> threads_;

    std::thread session_thread_;
    std::mutex session_mu_;  // for session_cv_
    std::condition_variable session_cv_;
};

}  // namespace tributary
