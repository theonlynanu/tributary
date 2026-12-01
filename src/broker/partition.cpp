#include "partition.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include "protocol/error_code.h"
#include "protocol/messages.h"
#include "storage/partition_log.h"
#include "storage/partition_state.h"
#include "storage/record_batch.h"

namespace tributary {

std::unique_ptr<Partition> Partition::Open(
    const std::string& topic, int32_t index, const std::string& dir,
    int32_t local_id, const std::vector<int32_t>& replicas,
    const PartitionLogOptions& options, std::string* error) {
    if (replicas.empty() || std::find(replicas.begin(), replicas.end(),
                                      local_id) == replicas.end()) {
        if (error) {
            *error = "broker" + std::to_string(local_id) + " is not a replica";
        }
        return nullptr;
    }

    auto log = PartitionLog::Open(dir, options, error);
    if (!log) return nullptr;

    // Read state file first
    PartitionState state;
    const StateStatus status = LoadPartitionState(dir, &state);
    if (status == StateStatus::kIoError) {
        if (error) {
            *error = dir + ": cannot read " + kPartitionStateFile;
        }
        return nullptr;
    }

    if (status != StateStatus::kOk) {
        state = PartitionState{};  // Missing or corrupt, HW set to 0
    }

    std::unique_ptr<Partition> p(
        new Partition(topic, index, dir, local_id, replicas, std::move(log)));
    p->open_info_.state_status = status;
    p->leader_epoch_ = state.leader_epoch;
    p->saved_high_watermark_ =
        status == StateStatus::kOk ? state.high_watermark : -1;

    // Saved HW cannot be above log end
    const int64_t leo = p->log_->log_end_offset();
    p->high_watermark_ =
        std::min(std::max<int64_t>(state.high_watermark, 0), leo);

    if (p->role_ == Role::kFollower && leo > p->high_watermark_) {
        // Records past HW may not be committed. HW cannot split a batch.
        if (!p->log_->TruncateTo(p->high_watermark_)) {
            if (error) {
                *error = dir + ": cannot truncate to high watermark " +
                         std::to_string(p->high_watermark_);
            }
            return nullptr;
        }
        p->open_info_.truncated_to_hw_records = leo - p->high_watermark_;
    }

    if (p->role_ == Role::kLeader) {
        p->AdvanceHighWatermarkLocked();  // no lock needed yet
    }
    return p;
}

Partition::Partition(std::string topic, int32_t index, std::string dir,
                     int32_t local_id, std::vector<int32_t> replicas,
                     std::unique_ptr<PartitionLog> log)
    : topic_(std::move(topic)),
      index_(index),
      dir_(std::move(dir)),
      local_id_(local_id),
      replicas_(std::move(replicas)),
      role_(replicas_.front() == local_id_ ? Role::kLeader : Role::kFollower),
      leader_id_(replicas_.front()),
      log_(std::move(log)) {
    if (role_ != Role::kLeader) return;

    // New leaders assume replicas are in sync, and give each follower a full
    // lag period to demonstrate.
    const std::chrono::steady_clock::time_point now =
        std::chrono::steady_clock::now();

    for (int32_t id : replicas_) {
        isr_.insert(id);
        if (id == local_id) {
            continue;
        }
        FollowerState fs;
        fs.last_caught_up = now;
        fs.last_fetch = now;
        fs.leader_leo_at_last_fetch = log_->log_end_offset();
        followers_[id] = fs;
    }
}

bool Partition::AdvanceHighWatermarkLocked() {
    int64_t min_leo = log_->log_end_offset();
    for (int32_t id : isr_) {
        if (id == local_id_) {
            continue;
        }
        min_leo = std::min(min_leo, followers_.at(id).leo);
    }

    if (min_leo <= high_watermark_) return false;  // Never update backwards

    high_watermark_ = min_leo;
    return true;
}

ProduceResult Partition::Append(std::vector<uint8_t>* batch, size_t min_isr,
                                int64_t* next_offset) {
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

    if (isr_.size() < min_isr) {
        result.error = ErrorCode::kNotEnoughReplicas;
        return result;
    }

    const int64_t base = log_->AppendAsLeader(batch, leader_epoch_);
    if (base < 0) {
        result.error = ErrorCode::kUnknownServerError;
        return result;
    }

    AdvanceHighWatermarkLocked();
    result.base_offset = base;
    if (next_offset) {
        *next_offset = log_->log_end_offset();
    }
    return result;
}

FetchResult Partition::Read(int64_t offset, size_t max_bytes) {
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

    switch (log_->Read(offset, high_watermark_, max_bytes, &result.batches)) {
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

FetchResult Partition::ReadForFollower(
    int32_t follower_id, int64_t offset, size_t max_bytes,
    std::chrono::steady_clock::time_point now, FollowerFetchEffects* effects) {
    FetchResult result;
    result.topic = topic_;
    result.partition = index_;
    *effects = FollowerFetchEffects{};

    std::lock_guard<std::mutex> lock(mu_);
    result.log_start_offset = log_->log_start_offset();
    if (role_ != Role::kLeader) {
        result.error = ErrorCode::kNotLeader;
    } else if (followers_.count(follower_id) == 0) {
        result.error = ErrorCode::kUnknownBroker;
    } else if (offset < log_->log_start_offset() ||
               offset > log_->log_end_offset()) {
        result.error = ErrorCode::kOffsetOutOfRange;
    }

    if (result.error != ErrorCode::kNone) {
        result.high_watermark = high_watermark_;
        return result;
    }

    // Record progress
    const int64_t leo = log_->log_end_offset();
    FollowerState& fs = followers_.at(follower_id);
    fs.leo = offset;

    // Check if caught up. Rather than check if the follower has everything,
    // checks if it has everything the leader did when it last answered this
    // follower. Only followers that continue to fall behind are removed from
    // the ISR.
    if (offset >= leo) {
        fs.last_caught_up = now;
    } else if (offset >= fs.leader_leo_at_last_fetch) {
        fs.last_caught_up = std::max(fs.last_caught_up, fs.last_fetch);
    }
    fs.leader_leo_at_last_fetch = leo;
    fs.last_fetch = now;

    // If outside the ISR and caught up, rejoin the ISR
    if (isr_.count(follower_id) == 0 && offset >= high_watermark_) {
        isr_.insert(follower_id);
        effects->isr_expanded = true;
    }

    // Check if HW should be updated
    effects->hw_advanced = AdvanceHighWatermarkLocked();
    result.high_watermark = high_watermark_;

    switch (log_->Read(offset, leo, max_bytes, &result.batches)) {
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

std::vector<int32_t> Partition::ShrinkIsr(
    std::chrono::steady_clock::time_point now,
    std::chrono::milliseconds max_lag, bool* hw_advanced) {
    std::vector<int32_t> removed;
    std::lock_guard<std::mutex> lock(mu_);

    if (hw_advanced) {
        *hw_advanced = false;
    }

    if (role_ != Role::kLeader) {
        return removed;
    }

    for (const auto& entry : followers_) {
        const int32_t id = entry.first;
        if (isr_.count(id) != 0 &&
            now - entry.second.last_caught_up > max_lag) {
            isr_.erase(id);
            removed.push_back(id);
        }
    }

    // Slow follower may have been the only thing holding the HW back
    if (!removed.empty()) {
        const bool moved = AdvanceHighWatermarkLocked();
        if (hw_advanced) {
            *hw_advanced = moved;
        }
    }
    return removed;
}

ErrorCode Partition::AppendReplicated(const uint8_t* data, size_t n,
                                      int64_t leader_hw) {
    std::lock_guard<std::mutex> lock(mu_);

    if (role_ == Role::kLeader) return ErrorCode::kInvalidRequest;

    if (n > 0 && !log_->AppendAsFollower(data, n)) {
        return errno == EINVAL ? ErrorCode::kCorruptMessage
                               : ErrorCode::kUnknownServerError;
    }

    // Leader HW only counts for records this replica actually has
    const int64_t hw = std::min(leader_hw, log_->log_end_offset());
    if (hw > high_watermark_) {
        high_watermark_ = hw;
    }
    return ErrorCode::kNone;
}

bool Partition::SaveState() {
    // Serialize saves and write the file outside mu_ (so fsyncs don't hold up
    // appends)
    std::lock_guard<std::mutex> save_lock(save_mu_);
    PartitionState state;
    {
        std::lock_guard<std::mutex> lock(mu_);

        if (high_watermark_ == saved_high_watermark_) return true;

        state.leader_epoch = leader_epoch_;
        state.high_watermark = high_watermark_;
    }

    if (!SavePartitionState(dir_, state)) {
        return false;
    }

    std::lock_guard<std::mutex> lock(mu_);
    saved_high_watermark_ = state.high_watermark;
    return true;
}

bool Partition::Flush() {
    bool ok;
    {
        std::lock_guard<std::mutex> lock(mu_);
        ok = log_->Flush();
    }
    return SaveState() && ok;
}

RecoveryInfo Partition::recovery() const {
    std::lock_guard<std::mutex> lock(mu_);
    return log_->recovery();
}

Partition::OpenInfo Partition::open_info() const {
    std::lock_guard<std::mutex> lock(mu_);
    return open_info_;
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

int32_t Partition::leader_id() const {
    std::lock_guard<std::mutex> lock(mu_);
    return leader_id_;
}

bool Partition::is_leader() const {
    std::lock_guard<std::mutex> lock(mu_);
    return role_ == Role::kLeader;
}

std::vector<int32_t> Partition::isr() const {
    std::lock_guard<std::mutex> lock(mu_);
    return std::vector<int32_t>(isr_.begin(), isr_.end());
}

size_t Partition::isr_size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return isr_.size();
}

}  // namespace tributary
