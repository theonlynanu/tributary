// Tests of Partition: roles, high watermark, ISR proposals, epoch fencing,
// follower appends and truncation. No network and no controller: "leaders"
// and "followers" are Partition objects in different directories, roles
// are handed out the way the broker applies the controller's table, and
// the bytes a leader returns from ReadForFollower go straight to a
// follower's AppendReplicated, as the replica fetcher does over TCP.

#include <chrono>
#include <cstdio>
#include <memory>
#include <ostream>
#include <string>
#include <vector>

#include "broker/partition.h"
#include "storage/file_io.h"
#include "storage/partition_state.h"
#include "storage/record_batch.h"
#include "test.h"
#include "test_util.h"

namespace tributary {

std::ostream& operator<<(std::ostream& os, ErrorCode e) {
    return os << ErrorName(e);
}

namespace {

using std::chrono::milliseconds;
using Clock = Partition::Clock;
using Effects = Partition::FollowerFetchEffects;
using V = std::vector<int32_t>;

const V kThree = {1, 2, 3};  // broker 1 is the preferred leader
constexpr size_t kMax = 1 << 20;

std::vector<uint8_t> batch_of(int n) {
    std::vector<Record> records(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i)
        records[static_cast<size_t>(i)].value = "v" + std::to_string(i);
    return EncodeBatch(records);
}

std::unique_ptr<Partition> open_raw(const TempDir& dir, int32_t local_id,
                                    const V& replicas) {
    std::string error;
    auto p = Partition::Open("t", 0, dir.path(), local_id, replicas,
                             PartitionLogOptions{}, &error);
    if (!p) std::cout << "  Open failed: " << error << "\n";
    return p;
}

// Opened with the role the controller's first table gives: the first
// replica leads in epoch 0, everyone in sync.
std::unique_ptr<Partition> open(const TempDir& dir, int32_t local_id,
                                const V& replicas = kThree,
                                Clock::time_point now = Clock::now()) {
    auto p = open_raw(dir, local_id, replicas);
    if (!p) return p;
    if (local_id == replicas.front()) {
        p->BecomeLeader(0, replicas, 0, now);
    } else {
        p->BecomeFollower(replicas.front(), 0);
    }
    return p;
}

int64_t append(Partition& leader, int n, size_t min_isr = 0) {
    std::vector<uint8_t> b = batch_of(n);
    return leader.Append(&b, min_isr).base_offset;
}

// One round of replication: `follower` fetches from `leader` at its LEO and
// appends what it gets. Returns the leader's effects.
Effects replicate(Partition& leader, Partition& follower, int32_t follower_id,
                  Clock::time_point now) {
    Effects fx;
    const int32_t epoch = follower.leader_epoch();
    const FetchResult r = leader.ReadForFollower(
        follower_id, follower.log_end_offset(), kMax, epoch, now, &fx);
    CHECK_EQ(r.error, ErrorCode::kNone);
    CHECK_EQ(follower.AppendReplicated(r.batches.data(), r.batches.size(),
                                       r.high_watermark, epoch),
             ErrorCode::kNone);
    return fx;
}

// The controller accepting whatever ISR the leader proposes. Returns the
// proposal (empty if there was none).
V accept_isr(Partition& leader, Clock::time_point now, milliseconds lag,
             bool* hw = nullptr) {
    V proposed;
    if (!leader.ProposedIsr(now, lag, &proposed)) return {};
    const bool moved = leader.ApplyIsr(proposed, leader.isr_version() + 1);
    if (hw) *hw = moved;
    return proposed;
}

// ---------------------------------------------------------------------------

void test_no_role_until_assigned() {
    TempDir dir;
    auto p = open_raw(dir, 1, kThree);
    CHECK(p->role() == Partition::Role::kNone);
    CHECK_EQ(p->leader_id(), -1);
    std::vector<uint8_t> b = batch_of(1);
    CHECK_EQ(p->Append(&b).error, ErrorCode::kNotLeader);
    CHECK_EQ(p->Read(0, kMax).error, ErrorCode::kNotLeader);
    Effects fx;
    CHECK_EQ(p->ReadForFollower(2, 0, kMax, 0, Clock::now(), &fx).error,
             ErrorCode::kNotLeader);
    CHECK_EQ(p->AppendReplicated(nullptr, 0, 0, 0), ErrorCode::kFencedEpoch);

    std::string error;
    TempDir d4;
    CHECK(Partition::Open("t", 0, d4.path(), 4, kThree, PartitionLogOptions{},
                          &error) == nullptr);
}

void test_single_replica_hw_follows_log() {
    TempDir dir;
    auto p = open(dir, 1, {1});
    CHECK(p->is_leader());
    CHECK(p->isr() == V({1}));
    int64_t next = -1;
    int32_t epoch = -1;
    std::vector<uint8_t> b = batch_of(3);
    CHECK_EQ(p->Append(&b, 1, &next, &epoch).base_offset, int64_t{0});
    CHECK_EQ(next, int64_t{3});
    CHECK_EQ(epoch, 0);
    CHECK_EQ(p->high_watermark(), int64_t{3});
}

void test_hw_is_min_leo_of_isr() {
    TempDir d1, d2, d3;
    auto leader = open(d1, 1);
    auto f2 = open(d2, 2);
    auto f3 = open(d3, 3);
    CHECK_EQ(f2->leader_id(), 1);
    const Clock::time_point t = Clock::now();

    append(*leader, 3);
    CHECK_EQ(leader->high_watermark(), int64_t{0});
    CHECK(leader->Read(0, kMax).batches.empty());  // nothing committed yet

    Effects fx = replicate(*leader, *f2, 2, t);
    CHECK(!fx.hw_advanced);
    replicate(*leader, *f2, 2, t);
    CHECK_EQ(leader->high_watermark(), int64_t{0});  // f3 still at 0
    replicate(*leader, *f3, 3, t);
    fx = replicate(*leader, *f3, 3, t);
    CHECK(fx.hw_advanced);
    CHECK_EQ(leader->high_watermark(), int64_t{3});
    CHECK(!leader->Read(0, kMax).batches.empty());
    CHECK_EQ(f3->high_watermark(), int64_t{3});

    std::vector<uint8_t> a, b;
    CHECK(ReadWholeFile(d1.path() + "/00000000000000000000.log", &a));
    CHECK(ReadWholeFile(d3.path() + "/00000000000000000000.log", &b));
    CHECK(a == b);
}

void test_follower_fetch_errors_and_epochs() {
    TempDir d1;
    auto leader = open(d1, 1);
    append(*leader, 2);
    leader->BecomeLeader(3, kThree, 5, Clock::now());  // a later term
    CHECK_EQ(leader->leader_epoch(), 3);
    Effects fx;
    const Clock::time_point now = Clock::now();
    CHECK_EQ(leader->ReadForFollower(9, 0, kMax, 3, now, &fx).error,
             ErrorCode::kUnknownBroker);
    CHECK_EQ(leader->ReadForFollower(2, 5, kMax, 3, now, &fx).error,
             ErrorCode::kOffsetOutOfRange);
    // A follower still on an older term is fenced; one that knows a newer
    // term means this leader is the stale one.
    CHECK_EQ(leader->ReadForFollower(2, 0, kMax, 2, now, &fx).error,
             ErrorCode::kFencedEpoch);
    CHECK_EQ(leader->ReadForFollower(2, 0, kMax, 4, now, &fx).error,
             ErrorCode::kNotLeader);
    const FetchResult r = leader->ReadForFollower(2, 2, kMax, 3, now, &fx);
    CHECK_EQ(r.error, ErrorCode::kNone);
    CHECK(r.batches.empty());
}

void test_follower_rejects_bad_or_stale_data() {
    TempDir d1, d2;
    auto leader = open(d1, 1);
    auto f2 = open(d2, 2);
    append(*leader, 2);
    Effects fx;
    FetchResult r = leader->ReadForFollower(2, 0, kMax, 0, Clock::now(), &fx);

    std::vector<uint8_t> bad = r.batches;
    bad.back() ^= 0x01;
    CHECK_EQ(f2->AppendReplicated(bad.data(), bad.size(), 2, 0),
             ErrorCode::kCorruptMessage);
    CHECK_EQ(f2->log_end_offset(), int64_t{0});
    // Data fetched in an epoch this follower has moved past is refused.
    f2->BecomeFollower(3, 1);
    CHECK_EQ(f2->AppendReplicated(r.batches.data(), r.batches.size(), 2, 0),
             ErrorCode::kFencedEpoch);
    CHECK_EQ(f2->AppendReplicated(r.batches.data(), r.batches.size(), 2, 1),
             ErrorCode::kNone);
    CHECK_EQ(f2->AppendReplicated(r.batches.data(), r.batches.size(), 2, 1),
             ErrorCode::kCorruptMessage);  // doesn't continue the log
    CHECK_EQ(f2->log_end_offset(), int64_t{2});
}

void test_min_isr_refuses_before_writing() {
    TempDir d1;
    auto leader = open(d1, 1);
    std::vector<uint8_t> b = batch_of(1);
    CHECK_EQ(leader->Append(&b, 3).error, ErrorCode::kNone);
    b = batch_of(1);
    CHECK_EQ(leader->Append(&b, 4).error, ErrorCode::kNotEnoughReplicas);
    CHECK_EQ(leader->log_end_offset(), int64_t{1});
}

void test_shrink_is_only_a_proposal_until_accepted() {
    TempDir d1, d2;
    const Clock::time_point t0 = Clock::now();
    auto leader = open(d1, 1, kThree, t0);
    auto f2 = open(d2, 2);
    const milliseconds lag(1000);

    append(*leader, 2);
    replicate(*leader, *f2, 2, t0);
    replicate(*leader, *f2, 2, t0);
    CHECK_EQ(leader->high_watermark(), int64_t{0});  // f3 never fetches

    V proposed;
    CHECK(!leader->ProposedIsr(t0 + milliseconds(500), lag,
                               &proposed));  // grace period
    replicate(*leader, *f2, 2, t0 + milliseconds(1400));
    CHECK(leader->ProposedIsr(t0 + milliseconds(1500), lag, &proposed));
    CHECK(proposed == V({1, 2}));

    // Proposing changes nothing: the HW stays held back until the
    // controller agrees (a deposed leader's proposal never would be).
    CHECK(leader->isr() == V({1, 2, 3}));
    CHECK_EQ(leader->high_watermark(), int64_t{0});

    // Accepted: applied, and the HW moves.
    CHECK(leader->ApplyIsr(proposed, 1));
    CHECK(leader->isr() == V({1, 2}));
    CHECK_EQ(leader->high_watermark(), int64_t{2});
    // An older or equal version is ignored.
    CHECK(!leader->ApplyIsr({1, 2, 3}, 1));
    CHECK(leader->isr() == V({1, 2}));

    std::vector<uint8_t> b = batch_of(1);
    CHECK_EQ(leader->Append(&b, 3).error, ErrorCode::kNotEnoughReplicas);
}

void test_follower_rejoins_after_catching_up() {
    TempDir d1, d2, d3;
    const Clock::time_point t0 = Clock::now();
    auto leader = open(d1, 1, kThree, t0);
    auto f2 = open(d2, 2);
    auto f3 = open(d3, 3);
    const milliseconds lag(1000);

    append(*leader, 2);
    replicate(*leader, *f2, 2, t0 + milliseconds(1100));
    replicate(*leader, *f2, 2, t0 + milliseconds(1100));
    CHECK(accept_isr(*leader, t0 + milliseconds(1200), lag) == V({1, 2}));
    append(*leader, 3);  // offsets 2-4; HW 2 until f2 has them

    Effects fx = replicate(*leader, *f3, 3, t0 + milliseconds(1300));
    CHECK(!fx.isr_change_wanted);  // fetched at 0, below the HW
    fx = replicate(*leader, *f3, 3, t0 + milliseconds(1300));
    CHECK(fx.isr_change_wanted);
    CHECK(accept_isr(*leader, t0 + milliseconds(1300), lag) == V({1, 2, 3}));
    CHECK(leader->isr() == V({1, 2, 3}));
    CHECK_EQ(leader->high_watermark(),
             int64_t{2});  // rejoining never lowers it
}

void test_removed_follower_must_fetch_to_rejoin() {
    // The controller drops follower 3 (it died). It was caught up when it
    // died, but that's old news: no proposal to add it back until it
    // fetches again.
    TempDir d1, d2, d3;
    const Clock::time_point t = Clock::now();
    auto leader = open(d1, 1, kThree, t);
    auto f2 = open(d2, 2);
    auto f3 = open(d3, 3);
    const milliseconds lag(1000);
    append(*leader, 2);
    for (int i = 0; i < 2; ++i) {
        replicate(*leader, *f2, 2, t);
        replicate(*leader, *f3, 3, t);
    }
    leader->ApplyIsr({1, 2},
                     1);  // the controller's doing (returns: did the HW move)
    CHECK(leader->isr() == V({1, 2}));
    V proposed;
    CHECK(!leader->ProposedIsr(t + milliseconds(10), lag, &proposed));

    // It comes back and fetches: now it may rejoin.
    const Effects fx = replicate(*leader, *f3, 3, t + milliseconds(20));
    CHECK(fx.isr_change_wanted);
    CHECK(leader->ProposedIsr(t + milliseconds(30), lag, &proposed));
    CHECK(proposed == V({1, 2, 3}));
}

void test_rejoin_needs_the_term_start_not_just_the_hw() {
    // A new leader whose HW lags behind what an earlier term committed: its
    // log has 5 records, but its HW is 0. A follower that has fetched only
    // up to the HW may be missing committed records, so it can't join until
    // it reaches the log end at the start of the term.
    TempDir d1, d3;
    const Clock::time_point t = Clock::now();
    {
        auto old = open(d1, 1, {1});
        append(*old, 5);  // committed in epoch 0
    }
    std::remove(
        (d1.path() + "/partition.state").c_str());  // its HW was never saved
    auto leader = open_raw(d1, 1, {1, 2, 3});
    CHECK_EQ(leader->high_watermark(), int64_t{0});
    leader->BecomeLeader(1, {1, 2}, 0,
                         t);  // 2 in the ISR, but hasn't fetched: HW stays 0
    CHECK_EQ(leader->high_watermark(), int64_t{0});

    auto f3 = open_raw(d3, 3, {1, 2, 3});
    f3->BecomeFollower(1, 1);
    Effects fx;
    FetchResult r = leader->ReadForFollower(3, 0, 1, 1, t,
                                            &fx);  // a small fetch: one batch
    CHECK_EQ(r.error, ErrorCode::kNone);
    CHECK(!fx.isr_change_wanted);  // offset 0 >= HW 0, but < term start 5
    V proposed;
    CHECK(!leader->ProposedIsr(t, milliseconds(1000), &proposed));

    CHECK_EQ(f3->AppendReplicated(r.batches.data(), r.batches.size(),
                                  r.high_watermark, 1),
             ErrorCode::kNone);
    r = leader->ReadForFollower(3, f3->log_end_offset(), kMax, 1, t, &fx);
    CHECK(fx.isr_change_wanted);  // at 5: has everything the leader had
    CHECK(leader->ProposedIsr(t, milliseconds(1000), &proposed));
    CHECK(proposed == V({1, 2, 3}));
}

void test_steady_writes_dont_drop_a_healthy_follower() {
    TempDir d1, d2;
    Clock::time_point t = Clock::now();
    auto leader = open(d1, 1, {1, 2}, t);
    auto f2 = open(d2, 2, {1, 2});
    const milliseconds lag(300);
    V proposed;
    for (int round = 0; round < 50; ++round) {
        append(*leader, 1);
        replicate(*leader, *f2, 2, t);
        append(*leader, 1);
        t += milliseconds(100);
        CHECK(!leader->ProposedIsr(t, lag, &proposed));
    }
    CHECK(leader->ProposedIsr(t + milliseconds(400), lag, &proposed));
    CHECK(proposed == V({1}));
}

void test_slow_follower_is_dropped_even_though_it_fetches() {
    TempDir d1, d2;
    Clock::time_point t = Clock::now();
    auto leader = open(d1, 1, {1, 2}, t);
    auto f2 = open(d2, 2, {1, 2});
    const milliseconds lag(300);
    append(*leader, 1);
    replicate(*leader, *f2, 2, t);
    bool dropped = false;
    for (int round = 0; round < 20 && !dropped; ++round) {
        t += milliseconds(100);
        append(*leader, 1);
        append(*leader, 1);
        Effects fx;
        const FetchResult r =
            leader->ReadForFollower(2, f2->log_end_offset(), 1, 0, t, &fx);
        BatchHeader h{};
        CHECK(CheckBatch(r.batches.data(), r.batches.size(), &h) ==
              BatchStatus::kOk);
        f2->AppendReplicated(r.batches.data(), h.total_size(), r.high_watermark,
                             0);
        V proposed;
        dropped = leader->ProposedIsr(t, lag, &proposed);
    }
    CHECK(dropped);
}

void test_new_term_resets_followers() {
    // Broker 2 takes over in epoch 1: it starts its own follower tracking,
    // keeps its whole log, and its HW waits for followers to report.
    TempDir d1, d2;
    const Clock::time_point t = Clock::now();
    auto leader = open(d1, 1, {1, 2}, t);
    auto f2 = open(d2, 2, {1, 2});
    append(*leader, 3);
    replicate(*leader, *f2, 2, t);  // f2 has 0-2, HW 0
    CHECK_EQ(f2->high_watermark(), int64_t{0});

    f2->BecomeLeader(1, {2}, 7, t);
    CHECK(f2->is_leader());
    CHECK_EQ(f2->leader_epoch(), 1);
    CHECK_EQ(f2->log_end_offset(), int64_t{3});  // not truncated
    CHECK(f2->isr() == V({2}));
    CHECK_EQ(f2->high_watermark(), int64_t{3});  // alone in the ISR: HW = LEO

    // The old leader, told to follow, truncates to its HW (0) and then
    // copies from the new one.
    CHECK_EQ(leader->BecomeFollower(2, 1), int64_t{3});
    CHECK_EQ(leader->log_end_offset(), int64_t{0});
    CHECK_EQ(leader->BecomeFollower(2, 1),
             int64_t{0});  // same term again: no-op
    replicate(*f2, *leader, 1, t);
    CHECK_EQ(leader->log_end_offset(), int64_t{3});
}

void test_diverged_follower_truncates() {
    // An old leader wrote a batch nobody else got, then lost leadership.
    // Its log is longer than the new leader's: OFFSET_OUT_OF_RANGE, then
    // truncate back to the committed prefix.
    TempDir d1, d2;
    const Clock::time_point t = Clock::now();
    auto old_leader = open(d1, 1, {1, 2}, t);
    auto f2 = open(d2, 2, {1, 2});
    append(*old_leader, 2);
    replicate(*old_leader, *f2, 2, t);
    replicate(*old_leader, *f2, 2, t);  // both have 0-1, HW 2 on the leader
    replicate(*old_leader, *f2, 2, t);  // f2 learns HW 2
    append(*old_leader, 5);             // 2-6 on the old leader only
    CHECK_EQ(old_leader->high_watermark(), int64_t{2});

    f2->BecomeLeader(1, {2}, 1, t);
    // The old leader becomes a follower; its HW (2) protects the committed
    // records and truncates the rest at once.
    CHECK_EQ(old_leader->BecomeFollower(2, 1), int64_t{5});
    CHECK_EQ(old_leader->log_end_offset(), int64_t{2});

    // Had it kept more than the new leader has (its HW was stale), the
    // leader would say so, and TruncateDiverged goes back further.
    Effects fx;
    const FetchResult r = f2->ReadForFollower(1, 9, kMax, 1, t, &fx);
    CHECK_EQ(r.error, ErrorCode::kOffsetOutOfRange);
    CHECK_EQ(old_leader->TruncateDiverged(r.high_watermark, 1),
             int64_t{0});  // already there
}

void test_state_saved_and_follower_truncates_to_hw() {
    TempDir d1, d2;
    {
        const Clock::time_point t = Clock::now();
        auto leader = open(d1, 1, {1, 2}, t);
        auto f2 = open(d2, 2, {1, 2});
        append(*leader, 2);
        replicate(*leader, *f2, 2, t);
        replicate(*leader, *f2, 2, t);
        CHECK(f2->SaveState());
        append(*leader, 3);
        replicate(*leader, *f2, 2, t);  // f2 has 2-4, but its HW is still 2
        CHECK(f2->Flush());
    }
    PartitionState s;
    CHECK(LoadPartitionState(d2.path(), &s) == StateStatus::kOk);
    CHECK_EQ(s.high_watermark, int64_t{2});

    // Reopened: no role, whole log, saved HW.
    auto f2 = open_raw(d2, 2, {1, 2});
    CHECK_EQ(f2->log_end_offset(), int64_t{5});
    CHECK_EQ(f2->high_watermark(), int64_t{2});
    // Told to follow: drops what may never have been committed.
    CHECK_EQ(f2->BecomeFollower(1, 0), int64_t{3});
    CHECK_EQ(f2->log_end_offset(), int64_t{2});
}

void test_epoch_saved_with_state() {
    TempDir d1;
    {
        auto p = open_raw(d1, 1, {1});
        p->BecomeLeader(4, {1}, 0, Clock::now());
        CHECK(p->Flush());
    }
    auto p = open_raw(d1, 1, {1});
    CHECK_EQ(p->leader_epoch(), 4);
}

void test_corrupt_state_means_hw_zero() {
    TempDir d1, d2;
    {
        auto leader = open(d1, 1, {1, 2});
        auto f2 = open(d2, 2, {1, 2});
        append(*leader, 4);
        replicate(*leader, *f2, 2, Clock::now());
    }
    WriteFileBytes(d2.path() + "/partition.state", {1, 2, 3});
    auto f2 = open_raw(d2, 2, {1, 2});
    CHECK(f2 != nullptr);
    CHECK(f2->open_info().state_status == StateStatus::kCorrupt);
    CHECK_EQ(f2->BecomeFollower(1, 0), int64_t{4});
    CHECK_EQ(f2->log_end_offset(), int64_t{0});
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::test_no_role_until_assigned();
    tributary::test_single_replica_hw_follows_log();
    tributary::test_hw_is_min_leo_of_isr();
    tributary::test_follower_fetch_errors_and_epochs();
    tributary::test_follower_rejects_bad_or_stale_data();
    tributary::test_min_isr_refuses_before_writing();
    tributary::test_shrink_is_only_a_proposal_until_accepted();
    tributary::test_follower_rejoins_after_catching_up();
    tributary::test_removed_follower_must_fetch_to_rejoin();
    tributary::test_rejoin_needs_the_term_start_not_just_the_hw();
    tributary::test_steady_writes_dont_drop_a_healthy_follower();
    tributary::test_slow_follower_is_dropped_even_though_it_fetches();
    tributary::test_new_term_resets_followers();
    tributary::test_diverged_follower_truncates();
    tributary::test_state_saved_and_follower_truncates_to_hw();
    tributary::test_epoch_saved_with_state();
    tributary::test_corrupt_state_means_hw_zero();
    return tributary::ReportResults();
}
