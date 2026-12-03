/**
 * A partition held by a broker.
 *
 * Partition wraps a PartitionLog with replica's role, leader epoch, and high
 * watermark. All methods use the partition's mutex to allow request thrads to
 * call them concurrently.
 */
#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include "protocol/error_code.h"
#include "protocol/messages.h"
#include "storage/partition_log.h"
#include "storage/partition_state.h"

namespace tributary {

class Partition {
   public:
    using Clock = std::chrono::steady_clock;

    enum class Role { kNone, kLeader, kFollower };

    /**
     * What a follower's fetch changed for the leader, so the broker knows who
     * to wake and what to log
     */
    struct FollowerFetchEffects {
        bool hw_advanced = false;        // high watermark has been updated
        bool isr_change_wanted = false;  // follower qualifies to rejoin the ISR
    };

    /**
     * What Open found beyond the log's own recovery
     */
    struct OpenInfo {
        StateStatus state_status = StateStatus::kMissing;
    };

    /**
     * Opens or creates this broker's replica of a partition in 'dir'.
     *
     * 'replicas' lists every replica's broker_id, preferred leader first. This
     * replica leads if 'local_id' is first. Loads the state file (missing or
     * corrupt -> HW=0) and, on followers, truncates log to the loaded HW.
     *
     * Returns nullptr with a message in *error if log or state cannot be read
     * or if truncation fails.
     */
    static std::unique_ptr<Partition> Open(
        const std::string& topic, int32_t index, const std::string& dir,
        int32_t local_id, const std::vector<int32_t>& replicas,
        const PartitionLogOptions& options, std::string* error);

    Partition(const Partition&) = delete;
    Partition& operator=(const Partition&) = delete;

    const std::string& topic() const { return topic_; }
    int32_t index() const { return index_; }
    const std::vector<int32_t>& replicas() const { return replicas_; }

    // --------------- Roles ---------------

    /**
     * Become (or stay) leader for 'leader_epoch', with controller's isr at
     * isr_version. On a new epoch, every follower starts over and has one lag
     * period from 'now' to show it is in sync.
     */
    void BecomeLeader(int32_t leader_epoch, const std::vector<int32_t>& isr,
                      int32_t isr_version, Clock::time_point now);

    /**
     * Become a follower of leader_id (-1 = no leader, partition is offline) for
     * leader_epoch. Truncates log to HW.
     *
     * Returns the number of records truncated, or -1 if truncation failed. Does
     * nothing if already a follower of the given leader.
     */
    int64_t BecomeFollower(int32_t leader_id, int32_t leader_epoch);

    /**
     * LEADER: Apply an ISR change that the controller approved. Ignored unless
     * isr_version is newer than current.
     *
     * Returns whether HW is advanced.
     */
    bool ApplyIsr(const std::vector<int32_t>& isr, int32_t isr_version);

    /**
     * Write this leader's updated ISR to *isr if it differs from its current
     * one.
     *
     * Returns false if nothing needs to be changed (and does nothing to *isr).
     */
    bool ProposedIsr(Clock::time_point now, std::chrono::milliseconds max_lag,
                     std::vector<int32_t>* isr) const;

    // --------------- Data ---------------

    /**
     * LEADER: Appends a single producer batch.
     *
     * 'batch' must be exactly one RecordBatch. Gets checked and stamped. If ISR
     * has fewer than 'min_isr' members, returns kNotEnoughReplicas.
     *
     * Returns the result and writes the next offset and leader epoch if
     * provided. Returns kNone with base offset, or kNotLeader, kCorruptMessage,
     * or kUnknownServerError.
     */
    ProduceResult Append(std::vector<uint8_t>* batch, size_t min_isr = 0,
                         int64_t* next_offset = nullptr,
                         int32_t* epoch = nullptr);

    /**
     * LEADER: Reads whole batches from offset for a consumer fetch response.
     *
     * Consumers see only up to the high watermark, followers read up to the log
     * end.
     *
     * Reports kNotLeader on follower replicas and kOffsetSetOutOfRange for
     * offsets beyond the log.
     */
    FetchResult Read(int64_t offset, size_t max_bytes);

    /**
     * LEADER: Serves a fetch from follower with follower_id up to the log end.
     *
     * 'offset' is the followers log end offset (LEO), which may add it back to
     * the ISR and may advance the HW.
     *
     * Errors: kNotLeader, kUnknownBroker (not a replica of this partition),
     * kOffsetOutOfRange (follower has more log than the leader)
     */
    FetchResult ReadForFollower(int32_t follower_id, int64_t offset,
                                size_t max_bytes, int32_t follower_epoch,
                                Clock::time_point now,
                                FollowerFetchEffects* effects);

    /**
     * FOLLOWER: Appends batches from a fetch response unchanged, and takes
     * leader's HW (capped to local LEO).
     *
     * 'data' may be empty if you want to only pass on the new HW.
     *
     * Errors: kInvalidRequest if this replica is the leader, kCorruptMessage if
     * any batch fails its checks, kUnknownServerError if the write fails.
     */
    ErrorCode AppendReplicated(const uint8_t* data, size_t n, int64_t leader_hw,
                               int32_t leader_epoch);

    /**
     * FOLLOWER: Truncate log to particular offset (leader's HW) if longer.
     *
     * Returns the number of records removed, or -1 on failure.
     */
    int64_t TruncateDiverged(int64_t offset, int32_t leader_epoch);

    // --------------- Persistence ---------------

    /**
     * Writes leader epoch and HW to the state file if the HW has changed since
     * the last save. Returns false on I/O error.
     */
    bool SaveState();

    /**
     * Fsyncs the log. Called on shutdown.
     */
    bool Flush();

    // --------------- Getters ---------------

    /**
     * What opening the log found, for logging during recovery.
     */
    RecoveryInfo recovery() const;
    OpenInfo open_info() const;

    int64_t high_watermark() const;
    int64_t log_end_offset() const;
    int32_t leader_epoch() const;
    int32_t leader_id() const;  // -1 = none known
    Role role() const;
    bool is_leader() const;
    std::vector<int32_t> isr() const;  // sorted. empty for followers
    size_t isr_size() const;           // 0 for followers
    int32_t isr_version() const;

   private:
    /**
     * What the leader knows about a follower.
     */
    struct FollowerState {
        int64_t leo = 0;  // fetch offset, has everything below

        // last time follower was known to be caught up
        Clock::time_point last_caught_up;

        // Leader's LEO when it last answered this follower
        int64_t leader_leo_at_last_fetch;

        // when the leader last answered this follower
        Clock::time_point last_fetch;

        // If it is outside the ISR and hasn't fetched since
        bool needs_fetch_to_rejoin = false;
    };

    /**
     * Returns whether follower f may join/rejoin the ISR. Caller holds mu_.
     */
    bool CanJoinIsrLocked(const FollowerState& f) const;

    Partition(std::string topic, int32_t index, std::string dir,
              int32_t local_id, std::vector<int32_t> replicas,
              std::unique_ptr<PartitionLog> log);

    /**
     * Recomputes HW from ISR. Returns true if it was updated. Caller holds mu_.
     */
    bool AdvanceHighWatermarkLocked();

    const std::string topic_;
    const int32_t index_;
    const std::string dir_;
    const int32_t local_id_;
    const std::vector<int32_t> replicas_;

    std::mutex save_mu_;  // serializes SaveState; taken before mu_, NEVER after
    mutable std::mutex mu_;  // Guards everything below
    Role role_ = Role::kNone;
    int32_t leader_id_ = -1;
    int32_t leader_epoch_ = 0;
    std::unique_ptr<PartitionLog> log_;
    int64_t high_watermark_ = 0;
    int64_t saved_high_watermark_ = -1;  // what is in state file (-1 = no save)
    int32_t saved_leader_epoch_ = -1;
    OpenInfo open_info_;
    std::map<int32_t, FollowerState> followers_;  // leader only
    std::set<int32_t> isr_;  // leader only, includes local_id_
    int32_t isr_version_ = -1;

    // leader only. The LEO when this term began. System should guarantee
    // records committed in previous terms are below this offset, and all
    // followers should reach it to join the ISR, regardless of HW
    int64_t term_start_offset_ = 0;
};

}  // namespace tributary
