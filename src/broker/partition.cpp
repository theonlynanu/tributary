#include "partition.h"

#include <algorithm>
#include <cerrno>
#include <utility>

#include "storage/record_batch.h"

namespace tributary {

std::unique_ptr<Partition> Partition::Open(
    const std::string& topic, int32_t index, const std::string& dir,
    int32_t local_id, const std::vector<int32_t>& replicas,
    const PartitionLogOptions& options, std::string* error) {
    if (replicas.empty() || std::find(replicas.begin(), replicas.end(),
                                      local_id) == replicas.end()) {
        if (error) {
            *error = "broker " + std::to_string(local_id) + " is not a replica";
        }
        return nullptr;
    }

    auto log = PartitionLog::Open(dir, options, error);
    if (!log) return nullptr;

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
    if (status == StateStatus::kOk) {
        p->saved_high_watermark_ = state.high_watermark;
        p->saved_leader_epoch_ = state.leader_epoch;
    }

    // Saved HW cannot be above log end
    p->high_watermark_ = std::min(std::max<int64_t>(state.high_watermark, 0),
                                  p->log_->log_end_offset());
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
      log_(std::move(log)) {}

// --------------- Roles ---------------

void Partition::BecomeLeader(int32_t leader_epoch,
                             const std::vector<int32_t>& isr,
                             int32_t isr_version, Clock::time_point now) {
    std::lock_guard<std::mutex> lock(mu_);
    const bool new_term =
        role_ != Role::kLeader || leader_epoch != leader_epoch_;
    role_ = Role::kLeader;
    leader_id_ = local_id_;
    leader_epoch_ = leader_epoch;
    if (new_term) {
        // log is kept whole, records above the HW from the previous term are
        // committed once the followers have them.
        followers_.clear();
        for (int32_t id : replicas_) {
            if (id == local_id_) continue;
            FollowerState f;
            f.last_caught_up = now;
            f.last_fetch = now;
            f.leader_leo_at_last_fetch = log_->log_end_offset();
            followers_[id] = f;
        }
        isr_version_ = -1;  // so the controller's ISR below applies
        term_start_offset_ = log_->log_end_offset();
    }
    if (isr_version > isr_version_) {
        isr_ = std::set<int32_t>(isr.begin(), isr.end());
        isr_.insert(
            local_id_);  // the controller always includes the leader; be sure
        isr_version_ = isr_version;
    }
    if (new_term) {
        // Followers outside the ISR must show up before they can rejoin.
        for (auto& entry : followers_) {
            entry.second.needs_fetch_to_rejoin = isr_.count(entry.first) == 0;
        }
    }
    AdvanceHighWatermarkLocked();
}

int64_t Partition::BecomeFollower(int32_t leader_id, int32_t leader_epoch) {
    std::lock_guard<std::mutex> lock(mu_);
    if (role_ == Role::kFollower && leader_id_ == leader_id &&
        leader_epoch_ == leader_epoch) {
        return 0;
    }
    // Records above the HW may never have been committed, new leader will
    // send the committed ones again. HW is always a batch boundary
    const int64_t leo = log_->log_end_offset();
    int64_t removed = 0;
    if (leo > high_watermark_) {
        if (!log_->TruncateTo(high_watermark_)) return -1;
        removed = leo - high_watermark_;
    }
    role_ = Role::kFollower;
    leader_id_ = leader_id;
    leader_epoch_ = leader_epoch;
    followers_.clear();
    isr_.clear();
    isr_version_ = -1;
    return removed;
}

bool Partition::ApplyIsr(const std::vector<int32_t>& isr, int32_t isr_version) {
    std::lock_guard<std::mutex> lock(mu_);
    if (role_ != Role::kLeader || isr_version <= isr_version_) return false;
    std::set<int32_t> next(isr.begin(), isr.end());
    next.insert(local_id_);

    // Followers leaving the ISR must fetch again before they can rejoin
    for (int32_t id : isr_) {
        const auto it = followers_.find(id);
        if (next.count(id) == 0 && it != followers_.end())
            it->second.needs_fetch_to_rejoin = true;
    }

    isr_ = next;
    isr_version_ = isr_version;
    return AdvanceHighWatermarkLocked();
}

bool Partition::CanJoinIsrLocked(const FollowerState& f) const {
    return !f.needs_fetch_to_rejoin &&
           f.leo >= std::max(high_watermark_, term_start_offset_);
}

bool Partition::ProposedIsr(Clock::time_point now,
                            std::chrono::milliseconds max_lag,
                            std::vector<int32_t>* isr) const {
    std::lock_guard<std::mutex> lock(mu_);
    if (role_ != Role::kLeader) return false;
    std::vector<int32_t> proposed;
    for (int32_t id : replicas_) {
        if (id == local_id_) {
            proposed.push_back(id);
            continue;
        }
        const FollowerState& f = followers_.at(id);
        const bool in_isr = isr_.count(id) != 0;
        const bool keeping_up = now - f.last_caught_up <= max_lag;
        // Out = in the ISR but not keeping up.
        // In: outside, and has every committed record (and is keeping up, so it
        // isn't dropped again at once).
        if (in_isr ? keeping_up : (CanJoinIsrLocked(f) && keeping_up)) {
            proposed.push_back(id);
        }
    }
    if (std::set<int32_t>(proposed.begin(), proposed.end()) == isr_)
        return false;
    *isr = proposed;
    return true;
}

bool Partition::AdvanceHighWatermarkLocked() {
    if (role_ != Role::kLeader) return false;
    int64_t min_leo = log_->log_end_offset();
    for (int32_t id : isr_) {
        if (id == local_id_) continue;
        const auto it = followers_.find(id);
        min_leo =
            std::min(min_leo, it == followers_.end() ? 0 : it->second.leo);
    }
    if (min_leo <= high_watermark_) return false;  // never backwards
    high_watermark_ = min_leo;
    return true;
}

// --------------- Data ---------------

ProduceResult Partition::Append(std::vector<uint8_t>* batch, size_t min_isr,
                                int64_t* next_offset, int32_t* epoch) {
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
    AdvanceHighWatermarkLocked();  // moves only if the leader is alone in the
                                   // ISR
    result.base_offset = base;
    if (next_offset) {
        *next_offset = log_->log_end_offset();
    }
    if (epoch) {
        *epoch = leader_epoch_;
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

FetchResult Partition::ReadForFollower(int32_t follower_id, int64_t offset,
                                       size_t max_bytes, int32_t follower_epoch,
                                       Clock::time_point now,
                                       FollowerFetchEffects* effects) {
    FetchResult result;
    result.topic = topic_;
    result.partition = index_;
    *effects = FollowerFetchEffects{};

    std::lock_guard<std::mutex> lock(mu_);
    result.log_start_offset = log_->log_start_offset();
    result.high_watermark = high_watermark_;
    if (role_ != Role::kLeader || follower_epoch > leader_epoch_) {
        // A follower that knows a newer epoch has heard of a newer leader.
        result.error = ErrorCode::kNotLeader;
    } else if (follower_epoch < leader_epoch_) {
        result.error =
            ErrorCode::kFencedEpoch;  // it hasn't heard of this term yet
    } else if (followers_.count(follower_id) == 0) {
        result.error = ErrorCode::kUnknownBroker;
    } else if (offset < log_->log_start_offset() ||
               offset > log_->log_end_offset()) {
        result.error = ErrorCode::kOffsetOutOfRange;
    }
    if (result.error != ErrorCode::kNone) return result;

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
    fs.needs_fetch_to_rejoin = false;

    // If outside the ISR and caught up, can rejoin the ISR
    effects->isr_change_wanted =
        isr_.count(follower_id) == 0 && CanJoinIsrLocked(fs);

    // Check if HW should be updated
    effects->hw_advanced = AdvanceHighWatermarkLocked();
    result.high_watermark = high_watermark_;

    switch (log_->Read(offset, leo, max_bytes, &result.batches)) {
        case ReadStatus::kOk:
            break;
        case ReadStatus::kOutOfRange:  // checked above, can't happen
            result.error = ErrorCode::kOffsetOutOfRange;
            break;
        case ReadStatus::kError:
            result.error = ErrorCode::kUnknownServerError;
            break;
    }
    return result;
}

ErrorCode Partition::AppendReplicated(const uint8_t* data, size_t n,
                                      int64_t leader_hw, int32_t leader_epoch) {
    std::lock_guard<std::mutex> lock(mu_);

    if (role_ != Role::kFollower || leader_epoch != leader_epoch_) {
        return ErrorCode::kFencedEpoch;
    }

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

int64_t Partition::TruncateDiverged(int64_t offset, int32_t leader_epoch) {
    std::lock_guard<std::mutex> lock(mu_);
    if (role_ != Role::kFollower || leader_epoch != leader_epoch_) return 0;
    // Go back to the committed prefix, up to the lower of the two HWs. Both are
    // batch boundaries, so truncation can't split a batch.
    const int64_t target = std::min(offset, high_watermark_);
    const int64_t leo = log_->log_end_offset();
    if (leo <= target) return 0;
    if (!log_->TruncateTo(target)) return -1;
    high_watermark_ = std::min(high_watermark_, target);
    return leo - target;
}

// --------------- Persistence ---------------

bool Partition::SaveState() {
    // Serialize saves and write the file outside mu_ (so fsyncs don't hold up
    // appends)
    std::lock_guard<std::mutex> save_lock(save_mu_);
    PartitionState state;
    {
        std::lock_guard<std::mutex> lock(mu_);
        if (high_watermark_ == saved_high_watermark_ &&
            leader_epoch_ == saved_leader_epoch_) {
            return true;
        }
        state.leader_epoch = leader_epoch_;
        state.high_watermark = high_watermark_;
    }

    if (!SavePartitionState(dir_, state)) return false;

    std::lock_guard<std::mutex> lock(mu_);
    saved_high_watermark_ = state.high_watermark;
    saved_leader_epoch_ = state.leader_epoch;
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

// --------------- Getters ---------------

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

Partition::Role Partition::role() const {
    std::lock_guard<std::mutex> lock(mu_);
    return role_;
}

bool Partition::is_leader() const {
    std::lock_guard<std::mutex> lock(mu_);
    return role_ == Role::kLeader;
}

std::vector<int32_t> Partition::isr() const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<int32_t> out;
    for (int32_t id : replicas_) {
        if (isr_.count(id) != 0) out.push_back(id);
    }
    return out;
}

size_t Partition::isr_size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return isr_.size();
}

int32_t Partition::isr_version() const {
    std::lock_guard<std::mutex> lock(mu_);
    return isr_version_;
}

}  // namespace tributary
