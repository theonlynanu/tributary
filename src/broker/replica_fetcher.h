/**
 * Followers' background thread that copies a leader's log into the broker's
 * follower replicas.
 *
 * Brokers run one ReplicaFetcher per leader it follows, covering all partitions
 * it follows from that leader. Thread loop:
 *      1. Connect to leader (retry w backoff while down)
 *      2. Send one Fetch for all partitions, each at local LEO with replica_id.
 *         LEader holds request until it has new data or wait runs out.
 *      3. Append each partition's batches unchanged and take the leader's HW
 *
 *  Stop with RequestStop() (non-blocking, thread safe), then Join().
 */
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "broker/partition.h"
#include "common/config.h"
#include "net/socket.h"

namespace tributary {

struct ReplicaFetcherOptions {
    std::chrono::milliseconds max_wait{500};
    int32_t max_bytes_per_partition = 1024 * 1024;  // per fetch
    std::chrono::milliseconds connect_timeout{2000};
    std::chrono::milliseconds retry_backoff{200};  // after failure
};

/**
 * A fetcher for broker 'local_id', copying partitions from a leader. Partitions
 * must outlive the fetcher. Nothing happens until Start() is called.
 */
class ReplicaFetcher {
   public:
    ReplicaFetcher(int32_t local_id, NodeAddress leader,
                   std::vector<Partition*> partitions,
                   ReplicaFetcherOptions options);
    ~ReplicaFetcher();  // RequestStop() and Join()

    ReplicaFetcher(const ReplicaFetcher&) = delete;
    ReplicaFetcher& operator=(const ReplicaFetcher&) = delete;

    void Start();

    /**
     * Asks thread to finish, waking it from a back-off and shutting down the
     * connection to interrupt a fetch in progress. Doesn't wait.
     */
    void RequestStop();

    /**
     * Waits for thread to finish. Call after RequestStop().
     */
    void Join();

    int32_t leader_id() const { return leader_.id; }

   private:
    void Loop();

    /**
     * Single fetch on socket. Returns false if connection must be dropped and
     * sets *had_error if partition reported an error.
     */
    bool FetchOnce(Socket& socket, int32_t correlation_id, bool* had_error);

    /**
     * Sleeps for d milliseconds, or until RequestStop(). Returns false if
     * stopping.
     */
    bool SleepFor(std::chrono::milliseconds d);

    const int32_t local_id_;
    const NodeAddress leader_;
    const std::vector<Partition*> partitions_;
    const ReplicaFetcherOptions options_;

    std::thread thread_;

    std::mutex mu_;  // guards everything below
    std::condition_variable cv_;
    bool stopping_ = false;
    Socket* active_ = nullptr;  // connection in use
};

}  // namespace tributary
