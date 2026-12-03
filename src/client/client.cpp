#include "client.h"

#include <thread>
#include <utility>

#include "common/hash.h"
#include "net/connect.h"
#include "protocol/rpc.h"

namespace tributary {
namespace {

constexpr std::chrono::milliseconds kRetryBackoff(100);

// Errors a leadership change explains
bool Retriable(ErrorCode e) {
    return e == ErrorCode::kNotLeader || e == ErrorCode::kFencedEpoch ||
           e == ErrorCode::kUnknownServerError;
}

}  // namespace

Client::Client(ClusterConfig config, std::chrono::milliseconds timeout)
    : config_(std::move(config)), timeout_(timeout) {}

template <typename Req, typename Resp>
bool Client::CallBroker(int32_t broker_id, const Req& request, Resp* response) {
    Socket* socket = ConnectionTo(broker_id);
    if (!socket) return false;
    if (Call(*socket, next_correlation_id_++, request, response) !=
        CallStatus::kOk) {
        connections_.erase(broker_id);  // closes, next call reconnects
        return false;
    }
    return true;
}

Socket* Client::ConnectionTo(int32_t broker_id) {
    const auto it = connections_.find(broker_id);

    if (it != connections_.end()) return &it->second;

    // Get address from metadata cache if present, otherwise from config
    std::string host;
    uint16_t port = 0;
    for (const BrokerInfo& b : metadata_.brokers) {
        if (b.broker_id == broker_id) {
            host = b.host;
            port = b.port;
        }
    }
    if (host.empty()) {
        const NodeAddress* b = config_.FindBroker(broker_id);

        if (!b) return nullptr;

        host = b->host;
        port = b->port;
    }

    Socket socket = ConnectTo(host, port, timeout_);
    if (!socket.valid()) return nullptr;

    // Broker stalling mid-request shouldn't hang the client. Longest fetch wait
    // on top of normal timeout.
    socket.SetRecvTimeout(timeout_ + std::chrono::milliseconds(30000));
    return &connections_.emplace(broker_id, std::move(socket)).first->second;
}

bool Client::RefreshMetadata(std::string* error) {
    MetadataRequest request;  // if empty, do every topic

    // start with different broker each time so stale tables don't keep sending
    // refreshes to the wrong leader
    const size_t n = config_.brokers.size();
    const size_t start = metadata_refreshes_++ % n;
    for (size_t i = 0; i < n; ++i) {
        const NodeAddress& b = config_.brokers[(start + i) % n];
        MetadataResponse response;
        if (CallBroker(b.id, request, &response)) {
            metadata_ = std::move(response);
            have_metadata_ = true;
            return true;
        }
    }
    if (error) {
        *error = "no broker answered a metadata request";
    }
    return false;
}

int32_t Client::PartitionCount(const std::string& topic) {
    if (!have_metadata_ && !RefreshMetadata()) return -1;

    for (const TopicMetadata& t : metadata_.topics) {
        if (t.name == topic && t.error == ErrorCode::kNone) {
            return static_cast<int32_t>(t.partitions.size());
        }
    }
    return -1;
}

int32_t Client::PartitionFor(const std::string& topic, const std::string& key) {
    const int32_t n = PartitionCount(topic);
    if (n <= 0) return -1;

    const uint32_t h = key.empty() ? round_robin_++ : Fnv1a32(key);

    return static_cast<int32_t>(h % static_cast<uint32_t>(n));
}

int32_t Client::LeaderOf(const std::string& topic, int32_t partition) const {
    for (const TopicMetadata& t : metadata_.topics) {
        if (t.name != topic) continue;

        for (const PartitionMetadata& p : t.partitions) {
            if (p.partition == partition) return p.leader_id;
        }
    }
    return -1;
}

bool Client::KnownPartition(const std::string& topic, int32_t partition) {
    const int32_t count = PartitionCount(topic);
    return partition >= 0 && partition < count;
}

ProduceResult Client::Produce(const std::string& topic, int32_t partition,
                              const std::vector<Record>& records,
                              int16_t acks) {
    ProduceResult failed;
    failed.topic = topic;
    failed.partition = partition;

    ProduceRequest request;
    request.acks = acks;
    request.timeout_ms = static_cast<int32_t>(timeout_.count());
    request.entries.push_back({topic, partition, EncodeBatch(records)});

    if (request.entries[0].batch.empty()) {
        failed.error = ErrorCode::kInvalidRequest;
        return failed;
    }

    const auto deadline = std::chrono::steady_clock::now() + timeout_;
    bool refresh = !have_metadata_;
    while (true) {
        if (refresh) RefreshMetadata();
        const int32_t leader = LeaderOf(topic, partition);
        if (leader < 0) {
            if (!KnownPartition(topic, partition)) {
                failed.error = ErrorCode::kUnknownTopicOrPartition;
                return failed;
            }
            failed.error =
                ErrorCode::kNotLeader;  // offline or an election in progress
        } else {
            ProduceResponse response;
            if (!CallBroker(leader, request, &response) ||
                response.results.size() != 1) {
                failed.error = ErrorCode::kUnknownServerError;
            } else if (!Retriable(response.results[0].error)) {
                return response.results[0];
            } else {
                failed.error = response.results[0].error;
            }
        }
        if (std::chrono::steady_clock::now() + kRetryBackoff >= deadline)
            return failed;
        std::this_thread::sleep_for(kRetryBackoff);
        refresh = true;
    }
}

FetchResult Client::Fetch(const std::string& topic, int32_t partition,
                          int64_t offset, std::vector<Record>* records,
                          std::chrono::milliseconds max_wait,
                          int32_t max_bytes) {
    FetchResult failed;
    failed.topic = topic;
    failed.partition = partition;

    FetchRequest request;
    request.replica_id = kConsumerReplicaId;
    request.max_wait_ms = static_cast<int32_t>(max_wait.count());
    request.min_bytes = 1;
    request.entries.push_back({topic, partition, offset, -1, max_bytes});

    const auto deadline = std::chrono::steady_clock::now() + timeout_;
    bool refresh = !have_metadata_;
    while (true) {
        if (refresh) RefreshMetadata();
        const int32_t leader = LeaderOf(topic, partition);
        FetchResult result;
        if (leader < 0) {
            if (!KnownPartition(topic, partition)) {
                failed.error = ErrorCode::kUnknownTopicOrPartition;
                return failed;
            }
            failed.error = ErrorCode::kNotLeader;
        } else {
            FetchResponse response;
            if (!CallBroker(leader, request, &response) ||
                response.results.size() != 1) {
                failed.error = ErrorCode::kUnknownServerError;
            } else if (Retriable(response.results[0].error)) {
                failed.error = response.results[0].error;
            } else {
                result = std::move(response.results[0]);
                // Decode every batch, keeping records at or after offset
                size_t pos = 0;
                while (result.error == ErrorCode::kNone &&
                       pos < result.batches.size()) {
                    BatchHeader h{};
                    std::vector<Record> decoded;
                    if (CheckBatch(result.batches.data() + pos,
                                   result.batches.size() - pos,
                                   &h) != BatchStatus::kOk ||
                        !DecodeRecords(result.batches.data() + pos,
                                       h.total_size(), &decoded)) {
                        result.error = ErrorCode::kCorruptMessage;
                        break;
                    }
                    for (Record& r : decoded) {
                        if (r.offset >= offset)
                            records->push_back(std::move(r));
                    }
                    pos += h.total_size();
                }
                result.batches.clear();
                return result;
            }
        }
        if (std::chrono::steady_clock::now() + kRetryBackoff >= deadline)
            return failed;
        std::this_thread::sleep_for(kRetryBackoff);
        refresh = true;
    }
}

}  // namespace tributary
