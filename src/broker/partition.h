/**
 * A partition held by a broker.
 *
 * Partition wraps a PartitionLog with replica's role, leader epoch, and high
 * watermark. All methods use the partition's mutex to allow request thrads to
 * call them concurrently.
 */
#pragma once

#include <memory>
#include <mutex>
#include <string>

#include "protocol/messages.h"
#include "storage/partition_log.h"

namespace tributary {

class Partition {
   public:
    enum class Role { kLeader, kFollower };

    static std::unique_ptr<Partition> Open(const std::string& topic,
                                           int32_t index,
                                           const std::string& dir, Role role,
                                           const PartitionLogOptions& options,
                                           std::string* error);

    Partition(const Partition&) = delete;
    Partition& operator=(const Partition&) = delete;

    const std::string& topic() const { return topic_; }
    int32_t index() const { return index_; }

    /**
     * Appends a single producer batch if this replica is the leader.
     *
     * 'batch' must be exactly one RecordBatch. Gets checked and stamped/
     *
     * Returns the result, kNone with base offset, or kNotLeader,
     * kCorruptMessage, or kUnknownServerError.
     */
    ProduceResult Append(std::vector<uint8_t>* batch);

    /**
     * Reads whole batches from offset for a fetch response.
     *
     * Consumers see only up to the high watermark, followers read up to the log
     * end.
     *
     * Reports kNotLeader on follower replicas and kOffsetSetOutOfRange for
     * offsets beyond the log.
     */
    FetchResult Read(int64_t offset, size_t max_bytes, bool for_follower);

    /**
     * Fsyncs the log. Called on shutdown.
     */
    bool Flush();

    /**
     * What opening the log found, for logging during recovery.
     */
    RecoveryInfo recovery() const;

    int64_t high_watermark() const;
    int64_t log_end_offset() const;
    int32_t leader_epoch() const;
    bool is_leader() const;

   private:
    Partition(std::string topic, int32_t index, Role role,
              std::unique_ptr<PartitionLog> log);

    const std::string topic_;
    const int32_t index_;

    mutable std::mutex mu_;  // Guards everything below
    Role role_;
    int32_t leader_epoch_ = 0;
    std::unique_ptr<PartitionLog> log_;
    int64_t high_watermark_ = 0;
};

}  // namespace tributary
