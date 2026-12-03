#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <ostream>
#include <string>
#include <vector>

#include "storage/partition_log.h"
#include "storage/record_batch.h"
#include "storage/segment.h"
#include "test.h"
#include "test_util.h"

namespace tributary {

// Lets CHECK_EQ print a ReadStatus (see test_util.h for why it lives here).
std::ostream& operator<<(std::ostream& os, ReadStatus s) {
    switch (s) {
        case ReadStatus::kOk:
            return os << "kOk";
        case ReadStatus::kOutOfRange:
            return os << "kOutOfRange";
        case ReadStatus::kError:
            return os << "kError";
    }
    return os << "ReadStatus(" << static_cast<int>(s) << ")";
}

namespace {

// Every record has a 20-byte value, so a batch of n records is exactly
// 24 + n * 33 bytes: easy to reason about when choosing segment sizes.
std::vector<uint8_t> make_batch(int records) {
    std::vector<Record> rs(static_cast<size_t>(records));
    for (auto& r : rs) {
        r.key = "k";
        r.value = std::string(20, 'v');
    }
    return EncodeBatch(rs);
}

constexpr size_t BatchSize(int records) {
    return 24 + static_cast<size_t>(records) * 33;
}

// Small segments and index intervals so tests exercise rolling and lookups.
PartitionLogOptions small_options() {
    PartitionLogOptions o;
    o.segment_bytes = 200;  // two 2-record batches (90 bytes each) per segment
    o.index_interval_bytes = 64;
    return o;
}

std::unique_ptr<PartitionLog> open_log(
    const std::string& dir, const PartitionLogOptions& o = small_options()) {
    std::string error;
    auto log = PartitionLog::Open(dir, o, &error);
    if (!log) std::cout << "  Open failed: " << error << "\n";
    return log;
}

int64_t append(PartitionLog* log, int records, int32_t epoch = 0) {
    std::vector<uint8_t> b = make_batch(records);
    return log->AppendAsLeader(&b, epoch);
}

// The base offset and record count of every batch in a buffer.
struct BatchInfo {
    int64_t base;
    int32_t count;
    int32_t epoch;
};

std::vector<BatchInfo> batches_in(const std::vector<uint8_t>& buf) {
    std::vector<BatchInfo> out;
    size_t pos = 0;
    while (pos < buf.size()) {
        BatchHeader h{};
        if (CheckBatch(buf.data() + pos, buf.size() - pos, &h) !=
            BatchStatus::kOk) {
            out.push_back({-1, -1, -1});  // makes any comparison fail visibly
            return out;
        }
        out.push_back({h.base_offset, h.record_count, h.leader_epoch});
        pos += h.total_size();
    }
    return out;
}

// Every record offset in a buffer, in order.
std::vector<int64_t> offsets_in(const std::vector<uint8_t>& buf) {
    std::vector<int64_t> out;
    for (const BatchInfo& b : batches_in(buf)) {
        for (int32_t i = 0; i < b.count; ++i) out.push_back(b.base + i);
    }
    return out;
}

std::vector<int64_t> range(int64_t from, int64_t to) {  // [from, to)
    std::vector<int64_t> v;
    for (int64_t i = from; i < to; ++i) v.push_back(i);
    return v;
}

std::vector<uint8_t> read_all(const PartitionLog& log) {
    std::vector<uint8_t> out;
    CHECK_EQ(
        log.Read(log.log_start_offset(), log.log_end_offset(), SIZE_MAX, &out),
        ReadStatus::kOk);
    return out;
}

// ---------------------------------------------------------------------------
// Opening

void test_open_new_partition() {
    TempDir dir;
    const std::string pdir = dir.file("orders-0");  // doesn't exist yet
    auto log = open_log(pdir);
    CHECK(log != nullptr);
    if (!log) return;

    CHECK_EQ(log->segment_count(), size_t{1});
    CHECK_EQ(log->log_start_offset(), int64_t{0});
    CHECK_EQ(log->log_end_offset(), int64_t{0});
    CHECK(!log->recovery().truncated);
    CHECK(ListFiles(pdir) ==
          std::vector<std::string>{"00000000000000000000.log"});
}

void test_other_files_are_ignored() {
    TempDir dir;
    {
        auto log = open_log(dir.path());
        append(log.get(), 2);
    }
    WriteFileBytes(dir.file("partition.state"), {1, 2, 3});
    WriteFileBytes(dir.file("partition.state.tmp"), {});
    WriteFileBytes(dir.file("notes.txt"), {'h', 'i'});

    auto log = open_log(dir.path());
    CHECK(log != nullptr);
    if (log) CHECK_EQ(log->log_end_offset(), int64_t{2});
}

// ---------------------------------------------------------------------------
// Appending as leader

void test_leader_assigns_offsets_and_epoch() {
    TempDir dir;
    auto log = open_log(dir.path(), PartitionLogOptions{});
    CHECK_EQ(append(log.get(), 3, 7), int64_t{0});
    CHECK_EQ(append(log.get(), 2, 7), int64_t{3});
    CHECK_EQ(append(log.get(), 1, 8), int64_t{5});
    CHECK_EQ(log->log_end_offset(), int64_t{6});

    const auto batches = batches_in(read_all(*log));
    CHECK_EQ(batches.size(), size_t{3});
    if (batches.size() == 3) {
        CHECK_EQ(batches[0].base, int64_t{0});
        CHECK_EQ(batches[1].base, int64_t{3});
        CHECK_EQ(batches[2].base, int64_t{5});
        CHECK_EQ(batches[0].epoch, 7);
        CHECK_EQ(batches[2].epoch, 8);
    }
    CHECK(offsets_in(read_all(*log)) == range(0, 6));
}

void test_leader_rejects_malformed_input() {
    TempDir dir;
    auto log = open_log(dir.path());
    append(log.get(), 2);

    // Two batches where one is expected.
    std::vector<uint8_t> two = make_batch(1);
    const std::vector<uint8_t> extra = make_batch(1);
    two.insert(two.end(), extra.begin(), extra.end());
    CHECK_EQ(log->AppendAsLeader(&two, 0), int64_t{-1});
    CHECK_EQ(errno, EINVAL);

    // A batch missing its last byte.
    std::vector<uint8_t> short_batch = make_batch(1);
    short_batch.pop_back();
    CHECK_EQ(log->AppendAsLeader(&short_batch, 0), int64_t{-1});

    // Nothing.
    std::vector<uint8_t> empty;
    CHECK_EQ(log->AppendAsLeader(&empty, 0), int64_t{-1});

    CHECK_EQ(log->log_end_offset(), int64_t{2});
    CHECK(offsets_in(read_all(*log)) == range(0, 2));
}

// ---------------------------------------------------------------------------
// Rolling into new segments

void test_rolls_into_new_segments() {
    TempDir dir;
    auto log = open_log(dir.path());  // 200-byte segments, 90-byte batches
    for (int i = 0; i < 10; ++i) CHECK_EQ(append(log.get(), 2), int64_t{i * 2});

    CHECK_EQ(log->segment_count(), size_t{5});
    CHECK(ListFiles(dir.path()) == std::vector<std::string>({
                                       "00000000000000000000.log",
                                       "00000000000000000004.log",
                                       "00000000000000000008.log",
                                       "00000000000000000012.log",
                                       "00000000000000000016.log",
                                   }));
    for (const std::string& name : ListFiles(dir.path())) {
        CHECK_EQ(FileSize(dir.file(name)), uint64_t{2 * BatchSize(2)});
    }
    CHECK(offsets_in(read_all(*log)) == range(0, 20));
}

void test_oversized_batch_gets_its_own_segment() {
    TempDir dir;
    auto log = open_log(dir.path());  // 200-byte segments
    append(log.get(), 2);             // 90 bytes in segment 0
    CHECK_EQ(append(log.get(), 10),
             int64_t{2});  // 354 bytes: rolls, then fits alone
    CHECK_EQ(append(log.get(), 2), int64_t{12});  // rolls again
    CHECK_EQ(log->segment_count(), size_t{3});
    CHECK(offsets_in(read_all(*log)) == range(0, 14));
}

// ---------------------------------------------------------------------------
// Reading

void test_read_starts_at_batch_containing_offset() {
    TempDir dir;
    auto log = open_log(dir.path());
    for (int i = 0; i < 10; ++i)
        append(log.get(), 2);  // batches [0-1] [2-3] ...

    // Every offset, read alone, returns exactly the batch that holds it.
    for (int64_t off = 0; off < log->log_end_offset(); ++off) {
        std::vector<uint8_t> out;
        CHECK_EQ(log->Read(off, log->log_end_offset(), 1, &out),
                 ReadStatus::kOk);
        const auto b = batches_in(out);
        CHECK_EQ(b.size(), size_t{1});
        if (b.size() == 1) CHECK_EQ(b[0].base, off - off % 2);
    }

    // Reading from the middle of a segment continues across later ones.
    std::vector<uint8_t> out;
    CHECK_EQ(log->Read(7, log->log_end_offset(), SIZE_MAX, &out),
             ReadStatus::kOk);
    CHECK(offsets_in(out) == range(6, 20));
}

void test_read_respects_max_bytes() {
    TempDir dir;
    auto log = open_log(dir.path());
    for (int i = 0; i < 6; ++i) append(log.get(), 2);
    std::vector<uint8_t> out;

    // Room for two batches exactly.
    CHECK_EQ(log->Read(0, log->log_end_offset(), 2 * BatchSize(2), &out),
             ReadStatus::kOk);
    CHECK(offsets_in(out) == range(0, 4));

    // One byte short of two: only one.
    CHECK_EQ(log->Read(0, log->log_end_offset(), 2 * BatchSize(2) - 1, &out),
             ReadStatus::kOk);
    CHECK(offsets_in(out) == range(0, 2));

    // Smaller than one batch: still one, so a reader can't get stuck.
    CHECK_EQ(log->Read(0, log->log_end_offset(), 1, &out), ReadStatus::kOk);
    CHECK(offsets_in(out) == range(0, 2));

    // Spanning a segment boundary (batches 2 and 3 are in different files).
    CHECK_EQ(log->Read(2, log->log_end_offset(), 2 * BatchSize(2), &out),
             ReadStatus::kOk);
    CHECK(offsets_in(out) == range(2, 6));
}

void test_read_respects_max_offset() {
    TempDir dir;
    auto log = open_log(dir.path());
    for (int i = 0; i < 6; ++i) append(log.get(), 2);  // LEO 12
    std::vector<uint8_t> out;

    // As a consumer with the high watermark at 4.
    CHECK_EQ(log->Read(0, 4, SIZE_MAX, &out), ReadStatus::kOk);
    CHECK(offsets_in(out) == range(0, 4));

    // A max_offset inside a batch excludes that batch entirely.
    CHECK_EQ(log->Read(0, 3, SIZE_MAX, &out), ReadStatus::kOk);
    CHECK(offsets_in(out) == range(0, 2));

    // Nothing readable yet.
    CHECK_EQ(log->Read(4, 4, SIZE_MAX, &out), ReadStatus::kOk);
    CHECK(out.empty());

    // max_offset past the end is clamped to the end.
    CHECK_EQ(log->Read(10, 1000, SIZE_MAX, &out), ReadStatus::kOk);
    CHECK(offsets_in(out) == range(10, 12));
}

void test_read_range_checks() {
    TempDir dir;
    auto log = open_log(dir.path());
    append(log.get(), 2);
    std::vector<uint8_t> out = {1, 2, 3};

    CHECK_EQ(log->Read(2, 2, SIZE_MAX, &out),
             ReadStatus::kOk);  // at the end: empty
    CHECK(out.empty());
    CHECK_EQ(log->Read(3, 3, SIZE_MAX, &out), ReadStatus::kOutOfRange);
    CHECK_EQ(log->Read(-1, 2, SIZE_MAX, &out), ReadStatus::kOutOfRange);
}

// ---------------------------------------------------------------------------
// Reopening and recovery

void test_reopen_continues() {
    TempDir dir;
    {
        auto log = open_log(dir.path());
        for (int i = 0; i < 7; ++i) append(log.get(), 2);
    }
    auto log = open_log(dir.path());
    CHECK_EQ(log->log_end_offset(), int64_t{14});
    CHECK_EQ(log->segment_count(), size_t{4});
    CHECK(!log->recovery().truncated);

    // Indexes were rebuilt: every offset is still found.
    for (int64_t off = 0; off < 14; ++off) {
        std::vector<uint8_t> out;
        log->Read(off, 14, 1, &out);
        const auto b = batches_in(out);
        CHECK(b.size() == 1 && b[0].base == off - off % 2);
    }

    CHECK_EQ(append(log.get(), 2), int64_t{14});
    CHECK(offsets_in(read_all(*log)) == range(0, 16));
}

void test_recovery_truncates_torn_tail() {
    TempDir dir;
    {
        auto log = open_log(dir.path());
        for (int i = 0; i < 5; ++i) append(log.get(), 2);
    }
    // Segments: [0-1][2-3] | [4-5][6-7] | [8-9]. Tear the last batch.
    const std::string newest = dir.file(SegmentFileName(8));
    ChopBytes(newest, 5);

    auto log = open_log(dir.path());
    CHECK(log != nullptr);
    if (!log) return;
    CHECK(log->recovery().truncated);
    CHECK_EQ(log->recovery().stop, ScanStop::kIncomplete);
    CHECK_EQ(log->recovery().bytes_removed, uint64_t{BatchSize(2) - 5});
    CHECK_EQ(log->log_end_offset(), int64_t{8});
    CHECK_EQ(FileSize(newest), uint64_t{0});  // the cut is on disk

    // Appends resume at the recovered end.
    CHECK_EQ(append(log.get(), 2), int64_t{8});
    CHECK(offsets_in(read_all(*log)) == range(0, 10));
}

void test_recovery_truncates_corrupt_tail() {
    TempDir dir;
    {
        auto log = open_log(dir.path());
        append(log.get(), 2);
        append(log.get(), 2);
    }
    // Flip a byte inside the second batch's records (its header is intact).
    FlipByte(dir.file(SegmentFileName(0)), BatchSize(2) + 40);

    auto log = open_log(dir.path());
    CHECK(log->recovery().truncated);
    CHECK_EQ(log->recovery().stop, ScanStop::kCorrupt);
    CHECK_EQ(log->log_end_offset(), int64_t{2});
    CHECK_EQ(FileSize(dir.file(SegmentFileName(0))), uint64_t{BatchSize(2)});
}

void test_damaged_sealed_segment_refuses_to_open() {
    TempDir dir;
    {
        auto log = open_log(dir.path());
        for (int i = 0; i < 5; ++i) append(log.get(), 2);
    }
    // Break the length field of the second batch in the first (sealed)
    // segment. Truncating there would throw away segments 4 and 8 too.
    const std::string sealed = dir.file(SegmentFileName(0));
    std::vector<uint8_t> bytes = ReadFileBytes(sealed);
    for (size_t i = 8; i < 12; ++i) bytes[BatchSize(2) + i] = 0xFF;
    WriteFileBytes(sealed, bytes);

    std::string error;
    CHECK(PartitionLog::Open(dir.path(), small_options(), &error) == nullptr);
    CHECK(!error.empty());
    CHECK_EQ(FileSize(sealed), uint64_t{bytes.size()});  // nothing was cut
}

void test_missing_segment_refuses_to_open() {
    TempDir dir;
    {
        auto log = open_log(dir.path());
        for (int i = 0; i < 5; ++i) append(log.get(), 2);
    }
    std::filesystem::remove(dir.file(SegmentFileName(4)));

    std::string error;
    CHECK(PartitionLog::Open(dir.path(), small_options(), &error) == nullptr);
    CHECK(error.find("missing") != std::string::npos);
}

// ---------------------------------------------------------------------------
// Appending as follower

void test_follower_copies_leader() {
    TempDir leader_dir, follower_dir;
    auto leader = open_log(leader_dir.path());
    PartitionLogOptions bigger = small_options();
    bigger.segment_bytes = 500;  // segment layout needn't match the leader's
    auto follower = open_log(follower_dir.path(), bigger);

    for (int i = 0; i < 9; ++i) append(leader.get(), 1 + i % 3, 4);

    // Fetch in small pieces until caught up, as a follower's fetch loop does.
    int rounds = 0;
    while (follower->log_end_offset() < leader->log_end_offset() &&
           rounds++ < 100) {
        std::vector<uint8_t> chunk;
        CHECK_EQ(leader->Read(follower->log_end_offset(),
                              leader->log_end_offset(), 150, &chunk),
                 ReadStatus::kOk);
        CHECK(follower->AppendAsFollower(chunk.data(), chunk.size()));
    }
    CHECK_EQ(follower->log_end_offset(), leader->log_end_offset());
    CHECK(read_all(*follower) ==
          read_all(*leader));  // byte for byte, epochs too
}

void test_follower_rejects_bad_input_atomically() {
    TempDir leader_dir, follower_dir;
    auto leader = open_log(leader_dir.path());
    auto follower = open_log(follower_dir.path());
    for (int i = 0; i < 3; ++i) append(leader.get(), 2);
    std::vector<uint8_t> all = read_all(*leader);  // batches at 0, 2, 4

    // Starts at offset 2 when the follower is at 0: a gap.
    const std::vector<uint8_t> from_two(all.begin() + BatchSize(2), all.end());
    CHECK(!follower->AppendAsFollower(from_two.data(), from_two.size()));
    CHECK_EQ(errno, EINVAL);

    // Good first batch, corrupt third: nothing at all is appended.
    std::vector<uint8_t> bad = all;
    bad[2 * BatchSize(2) + 40] ^= 0x01;
    CHECK(!follower->AppendAsFollower(bad.data(), bad.size()));

    // Cut off mid-batch: also refused.
    CHECK(!follower->AppendAsFollower(all.data(), all.size() - 1));

    CHECK_EQ(follower->log_end_offset(), int64_t{0});
    CHECK(read_all(*follower).empty());

    // The intact response is accepted.
    CHECK(follower->AppendAsFollower(all.data(), all.size()));
    CHECK_EQ(follower->log_end_offset(), int64_t{6});
}

void test_follower_chunk_across_segments_survives_reopen() {
    // One fetch response spanning several segments: written whole, fsynced
    // once at the end (and at each roll), and all there after a reopen.
    TempDir leader_dir, follower_dir;
    auto leader = open_log(leader_dir.path());
    for (int i = 0; i < 10; ++i) append(leader.get(), 2);
    const std::vector<uint8_t> all = read_all(*leader);
    {
        auto follower = open_log(follower_dir.path());  // 200-byte segments
        CHECK(follower->AppendAsFollower(all.data(), all.size()));
        CHECK_EQ(follower->log_end_offset(), int64_t{20});
        CHECK(follower->segment_count() > 1);
    }
    auto reopened = open_log(follower_dir.path());
    CHECK(!reopened->recovery().truncated);
    CHECK_EQ(reopened->log_end_offset(), int64_t{20});
    CHECK(read_all(*reopened) == all);
}

// ---------------------------------------------------------------------------
// Truncating

void test_truncate_within_segment() {
    TempDir dir;
    auto log = open_log(dir.path(), PartitionLogOptions{});
    append(log.get(), 3);
    append(log.get(), 2);
    append(log.get(), 1);  // [0-2][3-4][5]

    CHECK(log->TruncateTo(3));
    CHECK_EQ(log->log_end_offset(), int64_t{3});
    CHECK(offsets_in(read_all(*log)) == range(0, 3));
    CHECK_EQ(FileSize(dir.file(SegmentFileName(0))), uint64_t{BatchSize(3)});

    CHECK_EQ(append(log.get(), 1), int64_t{3});
    log.reset();
    log = open_log(dir.path(), PartitionLogOptions{});
    CHECK_EQ(log->log_end_offset(), int64_t{4});
    CHECK(!log->recovery().truncated);
}

void test_truncate_refuses_mid_batch_and_out_of_range() {
    TempDir dir;
    auto log = open_log(dir.path(), PartitionLogOptions{});
    append(log.get(), 3);
    append(log.get(), 2);  // [0-2][3-4]
    const uint64_t size = FileSize(dir.file(SegmentFileName(0)));

    CHECK(!log->TruncateTo(1));  // inside [0-2]
    CHECK(!log->TruncateTo(4));  // inside [3-4]
    CHECK(!log->TruncateTo(6));  // past the end
    CHECK(!log->TruncateTo(-1));
    CHECK(log->TruncateTo(5));  // at the end: nothing to do

    CHECK_EQ(log->log_end_offset(), int64_t{5});
    CHECK_EQ(FileSize(dir.file(SegmentFileName(0))), size);
}

void test_truncate_deletes_later_segments() {
    TempDir dir;
    auto log = open_log(dir.path());
    for (int i = 0; i < 10; ++i) append(log.get(), 2);  // segments 0,4,8,12,16

    CHECK(log->TruncateTo(8));  // exactly where segment 8 starts
    CHECK_EQ(log->log_end_offset(), int64_t{8});
    CHECK_EQ(log->segment_count(), size_t{2});
    CHECK(ListFiles(dir.path()) == std::vector<std::string>({
                                       "00000000000000000000.log",
                                       "00000000000000000004.log",
                                   }));

    // Appending rolls into a fresh segment 8.
    CHECK_EQ(append(log.get(), 2), int64_t{8});
    CHECK(offsets_in(read_all(*log)) == range(0, 10));

    // Truncating in the middle of a segment deletes the later ones too.
    for (int i = 0; i < 3; ++i) append(log.get(), 2);  // up to 16
    CHECK(log->TruncateTo(6));
    CHECK_EQ(log->segment_count(), size_t{2});
    CHECK(offsets_in(read_all(*log)) == range(0, 6));

    log.reset();
    log = open_log(dir.path());
    CHECK_EQ(log->log_end_offset(), int64_t{6});
}

void test_truncate_to_start() {
    TempDir dir;
    auto log = open_log(dir.path());
    for (int i = 0; i < 5; ++i) append(log.get(), 2);

    CHECK(log->TruncateTo(0));
    CHECK_EQ(log->log_end_offset(), int64_t{0});
    CHECK_EQ(log->segment_count(), size_t{1});
    CHECK(read_all(*log).empty());
    CHECK_EQ(append(log.get(), 2), int64_t{0});
}

// ---------------------------------------------------------------------------
// Fsync policy

void test_flush_when_not_syncing_every_append() {
    TempDir dir;
    PartitionLogOptions o = small_options();
    o.fsync_every_append = false;
    auto log = open_log(dir.path(), o);
    for (int i = 0; i < 5; ++i) append(log.get(), 2);
    CHECK(log->Flush());

    log.reset();
    log = open_log(dir.path(), o);
    CHECK_EQ(log->log_end_offset(), int64_t{10});
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::test_open_new_partition();
    tributary::test_other_files_are_ignored();
    tributary::test_leader_assigns_offsets_and_epoch();
    tributary::test_leader_rejects_malformed_input();
    tributary::test_rolls_into_new_segments();
    tributary::test_oversized_batch_gets_its_own_segment();
    tributary::test_read_starts_at_batch_containing_offset();
    tributary::test_read_respects_max_bytes();
    tributary::test_read_respects_max_offset();
    tributary::test_read_range_checks();
    tributary::test_reopen_continues();
    tributary::test_recovery_truncates_torn_tail();
    tributary::test_recovery_truncates_corrupt_tail();
    tributary::test_damaged_sealed_segment_refuses_to_open();
    tributary::test_missing_segment_refuses_to_open();
    tributary::test_follower_copies_leader();
    tributary::test_follower_rejects_bad_input_atomically();
    tributary::test_follower_chunk_across_segments_survives_reopen();
    tributary::test_truncate_within_segment();
    tributary::test_truncate_refuses_mid_batch_and_out_of_range();
    tributary::test_truncate_deletes_later_segments();
    tributary::test_truncate_to_start();
    tributary::test_flush_when_not_syncing_every_append();
    return tributary::ReportResults();
}
