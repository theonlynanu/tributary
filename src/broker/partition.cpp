#include "partition.h"

#include <memory>
#include <utility>

#include "protocol/error_code.h"
#include "protocol/messages.h"
#include "storage/partition_log.h"
#include "storage/record_batch.h"

namespace tributary {

std::unique_ptr<Partition> Partition::Open(const std::string& topic,
                                           int32_t index,
                                           const std::string& dir, Role role,
                                           const PartitionLogOptions& options,
                                           std::string* error) {
    auto log = PartitionLog::Open(dir, options, error);

    if (!log) return nullptr;
    return std::unique_ptr<Partition>(
        new Partition(topic, index, role, std::move(log)));
}

Partition::Partition(std::string topic, int32_t index, Role role,
                     std::unique_ptr<PartitionLog> log)
    : topic_(std::move(topic)),
      index_(index),
      role_(role),
      log_(std::move(log)) {
    high_watermark_ = log_->log_end_offset();
}

ProduceResult Partition::Append(std::vector<uint8_t>* batch) {
    ProduceResult result;
    result.topic = topic_;
    result.partition = index_;

    // Check batch before taking lock (checksum can be slow)
    BatchHeader h{};

    if (CheckBatch(batch->data(), batch->size(), &h) != BatchStatus::kOk ||
        h.total_size() != batch->size()) {
        result.error = ErrorCode::kCorruptMessage;
        return result;
    }

    std::lock_guard<std::mutex> lock(mu_);
    if (role_ != Role::kLeader) {
        result.error = ErrorCode::kNotLeader;
        return result;
    }

    const int64_t base = log_->AppendAsLeader(batch, leader_epoch_);

    if (base < 0) {
        result.error = ErrorCode::kUnknownServerError;
        return result;
    }

    high_watermark_ = log_->log_end_offset();
    result.base_offset = base;
    return result;
}

FetchResult Partition::Read(int64_t offset, size_t max_bytes,
                            bool for_follower) {
    FetchResult result;
    result.topic = topic_;
    result.partition = index_;

    std::lock_guard<std::mutex> lock(mu_);
    result.high_watermark = high_watermark_;
    result.log_start_offset = log_->log_start_offset();

    if (role_ != Role::kLeader) {
        result.error = ErrorCode::kNotLeader;
        return result;
    }

    const int64_t limit =
        for_follower ? log_->log_end_offset() : high_watermark_;
    switch (log_->Read(offset, limit, max_bytes, &result.batches)) {
        case ReadStatus::kOk:
            break;
        case ReadStatus::kOutOfRange:
            result.error = ErrorCode::kOffsetOutOfRange;
            break;
        case ReadStatus::kError:
            result.error = ErrorCode::kUnknownServerError;
            break;
    }
    return result;
}

bool Partition::Flush() {
    std::lock_guard<std::mutex> lock(mu_);
    return log_->Flush();
}

RecoveryInfo Partition::recovery() const {
    std::lock_guard<std::mutex> lock(mu_);
    return log_->recovery();
}

int64_t Partition::high_watermark() const {
    std::lock_guard<std::mutex> lock(mu_);
    return high_watermark_;
}

int64_t Partition::log_end_offset() const {
    std::lock_guard<std::mutex> lock(mu_);
    return log_->log_end_offset();
}

int32_t Partition::leader_epoch() const {
    std::lock_guard<std::mutex> lock(mu_);
    return leader_epoch_;
}

bool Partition::is_leader() const {
    std::lock_guard<std::mutex> lock(mu_);
    return role_ == Role::kLeader;
}

}  // namespace tributary
