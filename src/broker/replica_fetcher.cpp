#include "replica_fetcher.h"

#include <utility>

#include "common/log.h"
#include "net/connect.h"
#include "protocol/rpc.h"

namespace tributary {

ReplicaFetcher::ReplicaFetcher(int32_t local_id, NodeAddress leader,
                               std::vector<Partition*> partitions,
                               ReplicaFetcherOptions options)
    : local_id_(local_id),
      leader_(std::move(leader)),
      partitions_(std::move(partitions)),
      options_(options) {}

ReplicaFetcher::~ReplicaFetcher() {
    RequestStop();
    Join();
}

void ReplicaFetcher::Start() {
    thread_ = std::thread([this] { Loop(); });
}

void ReplicaFetcher::RequestStop() {
    std::lock_guard<std::mutex> lock(mu_);
    stopping_ = true;
    if (active_) {
        active_->Shutdown();
    }
    cv_.notify_all();
}

void ReplicaFetcher::Join() {
    if (thread_.joinable()) {
        thread_.join();
    }
}

bool ReplicaFetcher::SleepFor(std::chrono::milliseconds d) {
    std::unique_lock<std::mutex> lock(mu_);
    cv_.wait_for(lock, d, [this] { return stopping_; });
    return !stopping_;
}

void ReplicaFetcher::Loop() {
    LogInfo("replica_fetcher_started",
            {{"leader", leader_.id}, {"partitions", partitions_.size()}});
    bool reachable = true;  // last state logged, so changes are logged once
    int32_t correlation_id = 0;

    while (true) {
        // Connect
        std::string why;
        Socket socket = ConnectTo(leader_.host, leader_.port,
                                  options_.connect_timeout, &why);

        if (!socket.valid()) {
            if (reachable) {
                LogWarn("leader_unreachable",
                        {{"leader", leader_.id}, {"error", why}});
                reachable = false;
            }
            if (!SleepFor(options_.retry_backoff)) {
                break;
            }
            continue;
        }
        if (!reachable) {
            LogInfo("leader_reachable", {{"leader", leader_.id}});
            reachable = true;
        }

        // Long polling
        socket.SetRecvTimeout(options_.max_wait +
                              std::chrono::milliseconds(5000));

        {
            std::lock_guard<std::mutex> lock(mu_);
            if (stopping_) {
                break;
            }
            active_ = &socket;
        }

        // Fetch until connection fails or RequestStop()
        bool connected = true;
        while (connected) {
            bool had_error = false;
            correlation_id++;
            connected = FetchOnce(socket, correlation_id, &had_error);
            if (connected && had_error && !SleepFor(options_.retry_backoff)) {
                break;
            }
            std::lock_guard<std::mutex> lock(mu_);
            if (stopping_) break;
        }

        {
            std::lock_guard<std::mutex> lock(mu_);
            active_ = nullptr;
            if (stopping_) break;
        }

        if (!SleepFor(options_.retry_backoff)) break;
    }
    LogInfo("replica_fetcher_stopped", {{"leader", leader_.id}});
}

bool ReplicaFetcher::FetchOnce(Socket& socket, int32_t correlation_id,
                               bool* had_error) {
    std::vector<Partition*> wanted;
    std::vector<int32_t> epochs;
    FetchRequest request;
    request.replica_id = local_id_;
    request.max_wait_ms = static_cast<int32_t>(options_.max_wait.count());
    request.min_bytes = 1;

    for (Partition* p : partitions_) {
        if (p->role() != Partition::Role::kFollower ||
            p->leader_id() != leader_.id) {
            continue;
        }
        // Read epoch before offset
        const int32_t epoch = p->leader_epoch();
        wanted.push_back(p);
        epochs.push_back(epoch);
        request.entries.push_back({p->topic(), p->index(), p->log_end_offset(),
                                   epoch, options_.max_bytes_per_partition});
    }

    if (wanted.empty()) {
        // Nothing to fetch, broker will replace this fetcher.
        return SleepFor(options_.max_wait);
    }

    FetchResponse response;
    if (Call(socket, correlation_id, request, &response) != CallStatus::kOk) {
        return false;
    }
    if (response.results.size() != wanted.size()) {
        LogWarn("replica_fetch_bad_response", {{"leader", leader_.id}});
        return false;
    }

    // Leader answers in request order
    for (size_t i = 0; i < wanted.size(); i++) {
        Partition* p = wanted[i];
        const FetchResult& r = response.results[i];
        if (r.topic != p->topic() || r.partition != p->index()) {
            LogWarn("replica_fetch_bad_response", {{"leader", leader_.id}});
            return false;
        }
        ErrorCode error = r.error;
        if (error == ErrorCode::kNone) {
            error = p->AppendReplicated(r.batches.data(), r.batches.size(),
                                        r.high_watermark, epochs[i]);
        } else if (error == ErrorCode::kOffsetOutOfRange) {
            // replica log past leaders, reset to committed prefix and fetch
            // from there
            const int64_t removed =
                p->TruncateDiverged(r.high_watermark, epochs[i]);
            LogWarn("truncated_diverged_log",
                    {{"topic", p->topic()},
                     {"partition", p->index()},
                     {"leader", leader_.id},
                     {"records_removed", removed},
                     {"leader_high_watermark", r.high_watermark}});
            if (removed >= 0) continue;
        }
        if (error != ErrorCode::kNone) {
            *had_error = true;
            LogDebug("replica_fetch_error",
                     {{"topic", p->topic()},
                      {"partition", p->index()},
                      {"leader", leader_.id},
                      {"error", ErrorName(error)},
                      {"fetch_offset", request.entries[i].fetch_offset}});
        }
    }
    return true;
}

}  // namespace tributary
