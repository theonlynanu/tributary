/**
 * Broker: serves Produce, Fetch, and Metadata requests for the partitions it
 * holds.
 *
 * Threads:
 *  - Run()'s thread accepts connections, waking every 200ms to check if Stop()
 * is called
 *  - Each connection gets its own thread which: reads a request, handles it,
 * sends the response, and repeats until the client disconnect or the broker
 * stops. Cleints send one request at a time per-connection.
 *  - One ReplicaFetcher thread per leader this broker follows, copying that
 * leader's partitions
 *  - A maintenance thread that drops lagging followers from the ISR of the
 * partitions this broker leads and checkpoints HWs
 */
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "broker/partition.h"
#include "broker/replica_fetcher.h"
#include "common/config.h"
#include "net/listener.h"
#include "net/socket.h"
#include "protocol/messages.h"

namespace tributary {

/**
 * Settings for tests to override
 */
struct BrokerOptions {
    /**
     * Port to listen on. -1 means use the port in the config, 0 means any free
     * port (see Broker::port()).
     */
    int32_t listen_port = -1;
    PartitionLogOptions log_options;
    /**
     * acks=all needs at least this many in-sync replicas, leader included.
     * Capped at replicatoin factor, so single-replica topics still accept
     * acks=all.
     */
    size_t min_insync_replicas = 2;

    /**
     * Amount of time a follower can lag before leaving the ISR.
     */
    std::chrono::milliseconds replica_lag_max{5000};

    /**
     * How often high watermark is saved to state file
     */
    std::chrono::milliseconds hw_checkpoint_interval{1000};

    ReplicaFetcherOptions fetcher;

    /**
     * How often to heartbeat the controller.
     */
    std::chrono::milliseconds heartbeat_interval{250};

    /**
     * Controller's session timeout, beyond which a quiet broker is declared
     * dead by the controller.
     */
    std::chrono::milliseconds session_timeout{3000};
};

class Broker {
   public:
    /**
     * A broker with id in config. Nothing happens until Start().
     */
    Broker(ClusterConfig config, int32_t id, BrokerOptions options = {});

    /**
     * Stops the broker if still running and waits for its threads.
     */
    ~Broker();

    Broker(const Broker&) = delete;
    Broker& operator=(const Broker&) = delete;

    /**
     * Opens every partition this broker holds (recovering damaged logs) and
     * starts listening.
     *
     * Returns false if a partition cannot be opened or the port cannot be
     * bound.
     */
    bool Start(std::string* error);

    /**
     * Accepts and serves connections until Stop() is called, then waits for
     * connection threads to finish and flushes the logs.
     *
     * Call after a successful Start(), usually on the main thread.
     */
    void Run();

    /**
     * Asks Run() to return. Thread-safe; can be called concurrently, multiple
     * times, and from signal-handling threads.
     */
    void Stop();

    /**
     * Port listened on after Start()
     */
    uint16_t port() const { return listener_ ? listener_->port() : 0; }

    /**
     * Why the broker stopped itself, if it did. Empty otherwise.
     */
    std::string fatal_error() const;

    /**
     * TESTS ONLY: the controller thread sends nothing while paused, as if
     * the network between this broker and the controller were cut.
     */
    void PauseControllerLinkForTest(bool paused) {
        controller_paused_ = paused;
    }

    /**
     * Gets the partition by topic and index. Mostly for testing.
     */
    Partition* FindPartition(const std::string& topic, int32_t index) const;

   private:
    using PartitionKey = std::pair<std::string, int32_t>;

    // One client connection
    void Serve(Socket socket);

    // Request handlers.
    ProduceResponse HandleProduce(ProduceRequest& request);
    FetchResponse HandleFetch(const FetchRequest& request);
    MetadataResponse HandleMetadata(const MetadataRequest& request) const;

    struct PendingAck {
        size_t result_index;
        Partition* partition;
        int64_t next_offset;
        size_t required_isr;
        int32_t epoch;
    };
    void WaitForCommit(int32_t timeout_ms,
                       const std::vector<PendingAck>& pending,
                       ProduceResponse* response);

    // Controller thread and its parts
    void TalkToController();
    void ApplyTable(const BrokerHeartbeatResponse& table);
    void RebuildFetchers();

    /**
     * Sends ISR changes this broker's partition leaders want. Returns false if
     * broker needs to register again.
     */
    bool ProposeIsrChanges(Socket& socket, int64_t broker_epoch,
                           int32_t* correlation_id);
    void WakeControllerThread();

    /**
     * Steps down from partition leadership and forgets the table.
     */
    void FenceSelf(const std::string& why);

    /**
     * Maintenance thread
     */
    void Maintain();
    void CheckpointAll();

    // Wakes fetches waiting for new data. Returns new data version.
    uint64_t NotifyAppended();

    const ClusterConfig config_;
    const int32_t id_;
    const BrokerOptions options_;

    // Filled in by Start and never changed. Request threads can read without a
    // lock, Partitions handle their own locks internally.
    std::map<PartitionKey, std::unique_ptr<Partition>> partitions_;
    std::unique_ptr<Listener> listener_;

    std::atomic<bool> stopping_{false};

    // Open connections, so Stop() can access them to shut them down and Run can
    // wait for them to complete.
    std::mutex conn_mu_;
    std::set<Socket*> open_sockets_;
    std::vector<std::thread> threads_;

    // Controller thread and what it shares
    std::thread controller_thread_;
    mutable std::mutex controller_mu_;
    std::condition_variable controller_cv_;
    Socket* controller_socket_ = nullptr;
    bool controller_wake_ = false;
    std::atomic<bool> controller_paused_{false};
    std::string fatal_error_;

    // Latest table from controller, for metadata requests.
    mutable std::mutex table_mu_;
    std::vector<LeaderAndIsr> table_;
    bool have_table_ = false;

    // Created by Start(), stopped by Stop(), joined by Run()
    std::mutex fetchers_mu_;
    std::map<int32_t, std::unique_ptr<ReplicaFetcher>> fetchers_;
    std::map<int32_t, std::vector<Partition*>> fetcher_plan_;

    std::thread maintenance_;
    std::mutex maintenance_mu_;
    std::condition_variable maintenance_cv_;

    // Long polling. Bumped on append, fetches wait for changes
    std::mutex data_mu_;
    std::condition_variable data_cv_;
    uint64_t data_version_ = 0;
};

}  // namespace tributary
