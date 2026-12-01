// Tests of Partition's replication state: high watermark, ISR, follower
// appends and restarts. No network: a "leader" and "followers" are Partition
// objects in different directories, and the bytes a leader returns from
// ReadForFollower are handed straight to a follower's AppendReplicated,
// exactly as the replica fetcher will do over TCP.

#include <chrono>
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
using Clock = std::chrono::steady_clock;
using Effects = Partition::FollowerFetchEffects;

const std::vector<int32_t> kThree = {1, 2, 3};  // broker 1 leads
constexpr size_t kMax = 1 << 20;

std::vector<uint8_t> batch_of(int n) {
    std::vector<Record> records(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i)
        records[static_cast<size_t>(i)].value = "v" + std::to_string(i);
    return EncodeBatch(records);
}

std::unique_ptr<Partition> open(const TempDir& dir, int32_t local_id,
                                const std::vector<int32_t>& replicas = kThree) {
    std::string error;
    auto p = Partition::Open("t", 0, dir.path(), local_id, replicas,
                             PartitionLogOptions{}, &error);
    if (!p) std::cout << "  Open failed: " << error << "\n";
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
    const FetchResult r = leader.ReadForFollower(
        follower_id, follower.log_end_offset(), kMax, now, &fx);
    CHECK_EQ(r.error, ErrorCode::kNone);
    CHECK_EQ(follower.AppendReplicated(r.batches.data(), r.batches.size(),
                                       r.high_watermark),
             ErrorCode::kNone);
    return fx;
}

// ---------------------------------------------------------------------------

void test_single_replica_hw_follows_log() {
    TempDir dir;
    auto p = open(dir, 1, {1});
    CHECK(p->is_leader());
    CHECK(p->isr() == std::vector<int32_t>({1}));
    int64_t next = -1;
    std::vector<uint8_t> b = batch_of(3);
    CHECK_EQ(p->Append(&b, 1, &next).base_offset, int64_t{0});
    CHECK_EQ(next, int64_t{3});
    CHECK_EQ(p->high_watermark(), int64_t{3});
}

void test_roles_from_replica_list() {
    TempDir d1, d2, d4;
    auto leader = open(d1, 1);
    auto follower = open(d2, 2);
    CHECK(leader->is_leader());
    CHECK(!follower->is_leader());
    CHECK_EQ(follower->leader_id(), 1);
    CHECK(leader->isr() ==
          std::vector<int32_t>({1, 2, 3}));  // all assumed in sync at first
    CHECK(follower->isr().empty());

    std::string error;
    CHECK(Partition::Open("t", 0, d4.path(), 4, kThree, PartitionLogOptions{},
                          &error) == nullptr);

    // Each side refuses the other's job.
    std::vector<uint8_t> b = batch_of(1);
    CHECK_EQ(follower->Append(&b).error, ErrorCode::kNotLeader);
    CHECK_EQ(follower->Read(0, kMax).error, ErrorCode::kNotLeader);
    CHECK_EQ(leader->AppendReplicated(nullptr, 0, 0),
             ErrorCode::kInvalidRequest);
}

void test_hw_is_min_leo_of_isr() {
    TempDir d1, d2, d3;
    auto leader = open(d1, 1);
    auto f2 = open(d2, 2);
    auto f3 = open(d3, 3);
    const Clock::time_point t = Clock::now();

    append(*leader, 3);                              // offsets 0-2
    CHECK_EQ(leader->high_watermark(), int64_t{0});  // nobody else has them yet

    // Consumers see nothing above the HW.
    CHECK(leader->Read(0, kMax).batches.empty());

    // f2 gets the batch; the HW waits for f2's *next* fetch, which is how
    // the leader learns that f2 has it.
    Effects fx = replicate(*leader, *f2, 2, t);
    CHECK(!fx.hw_advanced);
    CHECK_EQ(f2->log_end_offset(), int64_t{3});
    replicate(*leader, *f2, 2, t);
    CHECK_EQ(leader->high_watermark(), int64_t{0});  // f3 still at 0

    replicate(*leader, *f3, 3, t);
    fx = replicate(*leader, *f3, 3, t);
    CHECK(fx.hw_advanced);
    CHECK_EQ(leader->high_watermark(), int64_t{3});
    CHECK(!leader->Read(0, kMax).batches.empty());

    // Followers learn the HW from the next response.
    CHECK_EQ(f3->high_watermark(), int64_t{3});
    CHECK_EQ(f2->high_watermark(), int64_t{0});
    replicate(*leader, *f2, 2, t);
    CHECK_EQ(f2->high_watermark(), int64_t{3});

    // The bytes are identical on every replica.
    std::vector<uint8_t> a, b;
    CHECK(ReadWholeFile(d1.path() + "/00000000000000000000.log", &a));
    CHECK(ReadWholeFile(d3.path() + "/00000000000000000000.log", &b));
    CHECK(a == b);
}

void test_follower_fetch_errors() {
    TempDir d1;
    auto leader = open(d1, 1);
    append(*leader, 2);
    Effects fx;
    CHECK_EQ(leader->ReadForFollower(9, 0, kMax, Clock::now(), &fx).error,
             ErrorCode::kUnknownBroker);
    CHECK_EQ(leader->ReadForFollower(2, 5, kMax, Clock::now(), &fx).error,
             ErrorCode::kOffsetOutOfRange);
    // At the log end: no data, no error.
    const FetchResult r =
        leader->ReadForFollower(2, 2, kMax, Clock::now(), &fx);
    CHECK_EQ(r.error, ErrorCode::kNone);
    CHECK(r.batches.empty());
}

void test_follower_rejects_bad_data() {
    TempDir d1, d2;
    auto leader = open(d1, 1);
    auto f2 = open(d2, 2);
    append(*leader, 2);
    Effects fx;
    FetchResult r = leader->ReadForFollower(2, 0, kMax, Clock::now(), &fx);

    std::vector<uint8_t> bad = r.batches;
    bad.back() ^= 0x01;
    CHECK_EQ(f2->AppendReplicated(bad.data(), bad.size(), 2),
             ErrorCode::kCorruptMessage);
    CHECK_EQ(f2->log_end_offset(), int64_t{0});
    CHECK_EQ(f2->high_watermark(),
             int64_t{0});  // can't take an HW for records it lacks

    CHECK_EQ(f2->AppendReplicated(r.batches.data(), r.batches.size(), 2),
             ErrorCode::kNone);
    // The same batch again doesn't continue the log.
    CHECK_EQ(f2->AppendReplicated(r.batches.data(), r.batches.size(), 2),
             ErrorCode::kCorruptMessage);
    CHECK_EQ(f2->log_end_offset(), int64_t{2});
}

void test_min_isr_refuses_before_writing() {
    TempDir d1;
    auto leader = open(d1, 1);
    std::vector<uint8_t> b = batch_of(1);
    CHECK_EQ(leader->Append(&b, 3).error, ErrorCode::kNone);  // ISR = 3
    b = batch_of(1);
    CHECK_EQ(leader->Append(&b, 4).error, ErrorCode::kNotEnoughReplicas);
    CHECK_EQ(leader->log_end_offset(),
             int64_t{1});  // the refused batch wasn't written
}

void test_shrink_drops_a_dead_follower_and_unblocks_hw() {
    TempDir d1, d2, d3;
    auto leader = open(d1, 1);
    auto f2 = open(d2, 2);
    const milliseconds lag(1000);
    const Clock::time_point t0 = Clock::now();

    // f3 never fetches. f2 keeps up.
    append(*leader, 2);
    replicate(*leader, *f2, 2, t0);
    replicate(*leader, *f2, 2, t0);
    CHECK_EQ(leader->high_watermark(), int64_t{0});  // f3's LEO is still 0

    // Within the grace period, nobody is dropped.
    CHECK(leader->ShrinkIsr(t0 + milliseconds(500), lag).empty());

    // After it, f3 goes, and the HW jumps to f2's LEO.
    replicate(*leader, *f2, 2, t0 + milliseconds(1400));  // f2 stays fresh
    bool hw_advanced = false;
    const std::vector<int32_t> removed =
        leader->ShrinkIsr(t0 + milliseconds(1500), lag, &hw_advanced);
    CHECK(removed == std::vector<int32_t>({3}));
    CHECK(hw_advanced);
    CHECK(leader->isr() == std::vector<int32_t>({1, 2}));
    CHECK_EQ(leader->high_watermark(), int64_t{2});

    // acks=all with min_insync_replicas 3 is now refused; 2 is fine.
    std::vector<uint8_t> b = batch_of(1);
    CHECK_EQ(leader->Append(&b, 3).error, ErrorCode::kNotEnoughReplicas);
    b = batch_of(1);
    CHECK_EQ(leader->Append(&b, 2).error, ErrorCode::kNone);
}

void test_follower_rejoins_after_catching_up() {
    TempDir d1, d2, d3;
    auto leader = open(d1, 1);
    auto f2 = open(d2, 2);
    auto f3 = open(d3, 3);
    const milliseconds lag(1000);
    const Clock::time_point t0 = Clock::now();

    append(*leader, 2);
    replicate(*leader, *f2, 2, t0 + milliseconds(1100));
    replicate(*leader, *f2, 2, t0 + milliseconds(1100));
    leader->ShrinkIsr(t0 + milliseconds(1200), lag);  // f3 out, HW = 2
    CHECK_EQ(leader->isr_size(), size_t{2});
    append(*leader, 3);  // offsets 2-4; HW stays 2 until f2 has them

    // f3 comes back. Its first fetch (offset 0, below the HW) doesn't
    // qualify; the fetch after (offset 5 >= HW) does.
    Effects fx = replicate(*leader, *f3, 3, t0 + milliseconds(1300));
    CHECK(!fx.isr_expanded);
    CHECK_EQ(f3->log_end_offset(), int64_t{5});
    fx = replicate(*leader, *f3, 3, t0 + milliseconds(1300));
    CHECK(fx.isr_expanded);
    CHECK(leader->isr() == std::vector<int32_t>({1, 2, 3}));

    // Rejoining never lowers the HW.
    CHECK_EQ(leader->high_watermark(), int64_t{2});
}

void test_steady_writes_dont_shrink_a_healthy_follower() {
    // Under constant writes, a follower is almost never at the very end of
    // the leader's log when it fetches: new batches land between fetches.
    // It must still count as in sync as long as it keeps pace.
    TempDir d1, d2;
    auto leader = open(d1, 1, {1, 2});
    auto f2 = open(d2, 2, {1, 2});
    const milliseconds lag(300);
    Clock::time_point t = Clock::now();

    for (int round = 0; round < 50; ++round) {
        append(*leader, 1);  // lands just before the follower's fetch
        replicate(*leader, *f2, 2, t);
        append(*leader, 1);  // and another just after
        t += milliseconds(100);
        CHECK(leader->ShrinkIsr(t, lag).empty());
    }
    CHECK_EQ(leader->isr_size(), size_t{2});

    // A follower that stops fetching is dropped once the lag passes.
    CHECK(leader->ShrinkIsr(t + milliseconds(400), lag) ==
          std::vector<int32_t>({2}));
}

void test_slow_follower_is_dropped_even_though_it_fetches() {
    // Fetching isn't enough: a follower that falls further behind on every
    // round is not keeping up.
    TempDir d1, d2;
    auto leader = open(d1, 1, {1, 2});
    auto f2 = open(d2, 2, {1, 2});
    const milliseconds lag(300);
    Clock::time_point t = Clock::now();

    append(*leader, 1);
    replicate(*leader, *f2, 2, t);  // caught up once
    bool dropped = false;
    for (int round = 0; round < 20 && !dropped; ++round) {
        t += milliseconds(100);
        append(*leader, 1);
        append(*leader, 1);
        // It only ever takes one batch per fetch, so it falls further behind.
        Effects fx;
        const FetchResult r =
            leader->ReadForFollower(2, f2->log_end_offset(), 1, t, &fx);
        BatchHeader h{};
        CHECK(CheckBatch(r.batches.data(), r.batches.size(), &h) ==
              BatchStatus::kOk);
        f2->AppendReplicated(r.batches.data(), h.total_size(),
                             r.high_watermark);
        dropped = !leader->ShrinkIsr(t, lag).empty();
    }
    CHECK(dropped);
}

void test_state_saved_and_follower_truncates_to_hw() {
    TempDir d1, d2;
    {
        auto leader = open(d1, 1, {1, 2});
        auto f2 = open(d2, 2, {1, 2});
        const Clock::time_point t = Clock::now();
        append(*leader, 2);
        replicate(*leader, *f2, 2, t);
        replicate(*leader, *f2, 2, t);  // HW 2 on both
        CHECK(f2->SaveState());
        CHECK(leader->SaveState());

        append(*leader, 3);             // offsets 2-4, not yet committed
        replicate(*leader, *f2, 2, t);  // f2 has them, but its HW is still 2
        CHECK_EQ(f2->log_end_offset(), int64_t{5});
        CHECK_EQ(f2->high_watermark(), int64_t{2});
        CHECK(f2->Flush());  // saves HW 2 again (unchanged: no write)
    }

    PartitionState s;
    CHECK(LoadPartitionState(d2.path(), &s) == StateStatus::kOk);
    CHECK_EQ(s.high_watermark, int64_t{2});

    // The follower restarts: records above its HW are dropped, to be
    // fetched again from the leader.
    auto f2 = open(d2, 2, {1, 2});
    CHECK_EQ(f2->log_end_offset(), int64_t{2});
    CHECK_EQ(f2->high_watermark(), int64_t{2});
    CHECK_EQ(f2->open_info().truncated_to_hw_records, int64_t{3});
    CHECK(f2->open_info().state_status == StateStatus::kOk);

    // The leader restarts: it keeps its whole log; its HW resumes from the
    // checkpoint and moves on once the follower reports in.
    auto leader = open(d1, 1, {1, 2});
    CHECK_EQ(leader->log_end_offset(), int64_t{5});
    CHECK_EQ(leader->high_watermark(), int64_t{2});
    const Clock::time_point t = Clock::now();
    replicate(*leader, *f2, 2, t);
    replicate(*leader, *f2, 2, t);
    CHECK_EQ(leader->high_watermark(), int64_t{5});
    CHECK_EQ(f2->log_end_offset(), int64_t{5});
}

void test_missing_or_corrupt_state() {
    TempDir d2;
    {
        auto f2 = open(d2, 2, {1, 2});
        CHECK(f2->open_info().state_status == StateStatus::kMissing);
    }
    // Unsaved HW: a follower with data but no state file starts again from 0.
    {
        TempDir d1;
        auto leader = open(d1, 1, {1, 2});
        auto f2 = open(d2, 2, {1, 2});
        append(*leader, 4);
        replicate(*leader, *f2, 2, Clock::now());
        CHECK_EQ(f2->log_end_offset(), int64_t{4});
    }
    WriteFileBytes(d2.path() + "/partition.state", {1, 2, 3});  // garbage
    auto f2 = open(d2, 2, {1, 2});
    CHECK(f2 != nullptr);
    CHECK(f2->open_info().state_status == StateStatus::kCorrupt);
    CHECK_EQ(f2->log_end_offset(), int64_t{0});
    CHECK_EQ(f2->open_info().truncated_to_hw_records, int64_t{4});
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::test_single_replica_hw_follows_log();
    tributary::test_roles_from_replica_list();
    tributary::test_hw_is_min_leo_of_isr();
    tributary::test_follower_fetch_errors();
    tributary::test_follower_rejects_bad_data();
    tributary::test_min_isr_refuses_before_writing();
    tributary::test_shrink_drops_a_dead_follower_and_unblocks_hw();
    tributary::test_follower_rejoins_after_catching_up();
    tributary::test_steady_writes_dont_shrink_a_healthy_follower();
    tributary::test_slow_follower_is_dropped_even_though_it_fetches();
    tributary::test_state_saved_and_follower_truncates_to_hw();
    tributary::test_missing_or_corrupt_state();
    return tributary::ReportResults();
}
