#include "broker.h"

#include <algorithm>
#include <cerrno>
#include <chrono>

#include "common/assignment.h"
#include "common/log.h"
#include "net/frame.h"
#include "protocol/rpc.h"

namespace tributary {
namespace {

/**
 * Per-partition read limit. Big enough for a max-size batch, small enough that
 * a response stays within the 64MiB frame limit.
 */
constexpr int32_t kMaxFetchBytesPerPartition = 16 * 1024 * 1024;

/** The longest a fetch may ask to wait. */
constexpr int32_t kMaxFetchWaitMs = 30000;

bool ValidAcks(int16_t acks) {
    return acks == 0 || acks == 1 || acks == kAcksAll;
}

}  // namespace

Broker::Broker(ClusterConfig config, int32_t id, BrokerOptions options)
    : config_(std::move(config)), id_(id), options_(std::move(options)) {}

Broker::~Broker() {
    Stop();

    // joins defensively so they are never destroyed while still joinable
    for (std::thread& t : threads_) {
        if (t.joinable()) {
            t.join();
        }
    }
}

bool Broker::Start(std::string* error) {
    const NodeAddress* self = config_.FindBroker(id_);

    if (!self) {
        if (error) {
            *error =
                "broker id " + std::to_string(id_) + " is not in the config";
        }
        return false;
    }

    // open every partition this broker holds a replica of
    for (const TopicConfig& topic : config_.topics) {
        for (int32_t p = 0; p < topic.partitions; p++) {
            const std::vector<int32_t> replicas =
                ReplicasFor(config_, topic.name, p);
            if (std::find(replicas.begin(), replicas.end(), id_) ==
                replicas.end()) {
                continue;
            }

            const std::string dir = config_.PartitionDir(id_, topic.name, p);
            std::string why;
            auto partition = Partition::Open(topic.name, p, dir, id_, replicas,
                                             options_.log_options, &why);

            if (!partition) {
                if (error) {
                    *error = topic.name + "-" + std::to_string(p) + ": " + why;
                }
                return false;
            }

            const RecoveryInfo info = partition->recovery();
            if (info.truncated) {
                LogWarn("recovery_truncated",
                        {{"topic", topic.name},
                         {"partition", p},
                         {"bytes_removed", info.bytes_removed}});
            }
            const Partition::OpenInfo open = partition->open_info();
            if (open.state_status == StateStatus::kCorrupt) {
                LogWarn("state_file_corrupt",
                        {{"topic", topic.name}, {"partition", p}});
            }

            if (open.truncated_to_hw_records > 0) {
                LogInfo("truncated_to_high_watermark",
                        {{"topic", topic.name},
                         {"partition", p},
                         {"records_removed", open.truncated_to_hw_records}});
            }

            LogInfo("partition_opened",
                    {{"topic", topic.name},
                     {"partition", p},
                     {"role", partition->is_leader() ? "leader" : "follower"},
                     {"leader", partition->leader_id()},
                     {"log_end_offset", partition->log_end_offset()},
                     {"high_watermark", partition->high_watermark()}});

            partitions_[{topic.name, p}] = std::move(partition);
        }
    }

    const uint16_t port = options_.listen_port >= 0
                              ? static_cast<uint16_t>(options_.listen_port)
                              : self->port;
    listener_ = Listener::Listen(port, error);
    if (!listener_) return false;

    LogInfo("broker_started",
            {{"port", listener_->port()}, {"partitions", partitions_.size()}});
    return true;
}

void Broker::Run() {
    while (!stopping_) {
        Socket socket;
        const IoStatus status =
            listener_->Accept(&socket, std::chrono::milliseconds(200));

        if (status == IoStatus::kTimeout) continue;

        if (status != IoStatus::kOk) {
            LogWarn("accept_failed", {{"errno", errno}});
            continue;
        }

        std::lock_guard<std::mutex> lock(conn_mu_);
        threads_.emplace_back(
            [this, s = std::move(socket)]() mutable { Serve(std::move(s)); });
    }

    // Stop() has shut down all connections, now waits for their threads
    std::vector<std::thread> threads;
    {
        std::lock_guard<std::mutex> lock(conn_mu_);
        threads.swap(threads_);
    }

    for (std::thread& t : threads) {
        t.join();
    }

    for (auto& entry : partitions_) {
        entry.second->Flush();
    }
    LogInfo("broker_stopped");
}

void Broker::Stop() {
    {
        std::lock_guard<std::mutex> lock(conn_mu_);
        if (stopping_.exchange(true)) return;  // already stopping
        for (Socket* s : open_sockets_) s->Shutdown();
    }
    // Wake fetches waiting for data so they answer and their threads exit.
    std::lock_guard<std::mutex> lock(data_mu_);
    data_cv_.notify_all();
}

Partition* Broker::FindPartition(const std::string& topic,
                                 int32_t index) const {
    const auto it = partitions_.find({topic, index});
    return it == partitions_.end() ? nullptr : it->second.get();
}

uint64_t Broker::NotifyAppended() {
    uint64_t version;
    {
        std::lock_guard<std::mutex> lock(data_mu_);
        version = data_version_++;
    }
    data_cv_.notify_all();
    return version;
}

void Broker::Serve(Socket socket) {
    // Register so Stop() can shut this connection down. Checking stopping_
    // under the same lock Stop() takes means a connection accepted just as
    // the broker stops is either shut down by Stop() or never served.
    {
        std::lock_guard<std::mutex> lock(conn_mu_);
        if (stopping_) return;
        open_sockets_.insert(&socket);
    }

    std::vector<uint8_t> payload;
    while (RecvFrame(socket, &payload) == IoStatus::kOk) {
        MessageHeader header{};
        if (!PeekHeader(payload, &header)) break;

        IoStatus sent = IoStatus::kError;
        bool decoded = false;
        switch (header.type) {
            case MessageType::kProduceRequest: {
                ProduceRequest req;
                if ((decoded = DecodeMessage(payload, &req))) {
                    sent = SendMessage(socket, header.correlation_id,
                                       HandleProduce(req));
                }
                break;
            }
            case MessageType::kFetchRequest: {
                FetchRequest req;
                if ((decoded = DecodeMessage(payload, &req))) {
                    sent = SendMessage(socket, header.correlation_id,
                                       HandleFetch(req));
                }
                break;
            }
            case MessageType::kMetadataRequest: {
                MetadataRequest req;
                if ((decoded = DecodeMessage(payload, &req))) {
                    sent = SendMessage(socket, header.correlation_id,
                                       HandleMetadata(req));
                }
                break;
            }
            default:
                break;
        }

        if (!decoded) {
            // An unknown or malformed request: the client and broker disagree
            // about the protocol, so there's no safe reply. Close.
            LogWarn("bad_request", {{"type", static_cast<int>(header.type)},
                                    {"bytes", payload.size()}});
            break;
        }
        if (sent != IoStatus::kOk) break;
    }

    std::lock_guard<std::mutex> lock(conn_mu_);
    open_sockets_.erase(&socket);
}

ProduceResponse Broker::HandleProduce(ProduceRequest& request) {
    ProduceResponse response;
    bool appended = false;

    for (ProduceEntry& entry : request.entries) {
        ProduceResult result;
        result.topic = entry.topic;
        result.partition = entry.partition;

        Partition* partition = FindPartition(entry.topic, entry.partition);
        if (!ValidAcks(request.acks)) {
            result.error = ErrorCode::kInvalidRequest;
        } else if (!partition) {
            result.error = ErrorCode::kUnknownTopicOrPartition;
        } else {
            result = partition->Append(&entry.batch);
            appended |= result.error == ErrorCode::kNone;
        }
        response.results.push_back(std::move(result));
    }

    if (appended) NotifyAppended();
    return response;
}

FetchResponse Broker::HandleFetch(const FetchRequest& request) {
    const bool for_follower = request.replica_id != kConsumerReplicaId;
    const int32_t wait_ms = std::clamp(request.max_wait_ms, 0, kMaxFetchWaitMs);
    const std::chrono::steady_clock::time_point deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);

    while (true) {
        // Note the version before reading, not after
        uint64_t seen;
        {
            std::lock_guard<std::mutex> lock(data_mu_);
            seen = data_version_;
        }

        FetchResponse response;
        size_t total_bytes = 0;
        bool any_error = false;
        for (const FetchEntry& entry : request.entries) {
            Partition* partition = FindPartition(entry.topic, entry.partition);
            if (!partition) {
                FetchResult missing;
                missing.topic = entry.topic;
                missing.partition = entry.partition;
                missing.error = ErrorCode::kUnknownTopicOrPartition;
                response.results.push_back(std::move(missing));
                any_error = true;
                continue;
            }
            const int32_t max_bytes = static_cast<size_t>(
                std::clamp(entry.max_bytes, 1, kMaxFetchBytesPerPartition));

            FetchResult result;
            if (!for_follower) {
                result = partition->Read(entry.fetch_offset, max_bytes);
            } else {
                Partition::FollowerFetchEffects effects;
                result = partition->ReadForFollower(
                    request.replica_id, entry.fetch_offset, max_bytes,
                    std::chrono::steady_clock::now(), &effects);

                if (effects.isr_expanded) {
                    LogInfo("isr_expanded",
                            {{"topic", entry.topic},
                             {"partition", entry.partition},
                             {"replica", request.replica_id},
                             {"isr_size", partition->isr_size()}});
                }

                if (effects.hw_advanced) {
                    // Wake acks=all producers and consumers waiting on the HW.
                    const uint64_t version = NotifyAppended();
                    if (version == seen + 1) {
                        seen = version;
                    }
                }
            }

            // Saw this pattern for error aggregation, really wanted to use it
            any_error |= result.error != ErrorCode::kNone;
            total_bytes += result.batches.size();
            response.results.push_back(std::move(result));
        }

        // Answer now if there is enough data, an error to report, no
        // time left, or broker is stopping.
        if (total_bytes >=
                static_cast<size_t>(std::max(request.min_bytes, 1)) ||
            any_error || stopping_ ||
            std::chrono::steady_clock::now() >= deadline) {
            return response;
        }

        std::unique_lock<std::mutex> lock(data_mu_);
        const bool woke = data_cv_.wait_until(lock, deadline, [&] {
            return data_version_ != seen || stopping_.load();
        });
        if (!woke) return response;  // timed out with nothing new
    }
}

MetadataResponse Broker::HandleMetadata(const MetadataRequest& request) const {
    MetadataResponse response;
    for (const NodeAddress& b : config_.brokers) {
        response.brokers.push_back({b.id, b.host, b.port});
    }

    std::vector<std::string> names = request.topics;
    if (names.empty()) {
        for (const TopicConfig& t : config_.topics) names.push_back(t.name);
    }

    for (const std::string& name : names) {
        TopicMetadata topic;
        topic.name = name;
        const TopicConfig* tc = config_.FindTopic(name);
        if (!tc) {
            topic.error = ErrorCode::kUnknownTopicOrPartition;
        } else {
            for (int32_t p = 0; p < tc->partitions; ++p) {
                const std::vector<int32_t> replicas =
                    ReplicasFor(config_, name, p);
                topic.partitions.push_back({p, replicas.front(), 0});
            }
        }
        response.topics.push_back(std::move(topic));
    }
    return response;
}

}  // namespace tributary
