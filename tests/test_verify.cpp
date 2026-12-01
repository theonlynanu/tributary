// Tests of the record-checking logic shared by loadgen and checker.

#include <string>

#include "test.h"
#include "verify/verify.h"

namespace tributary {
namespace {

AckedBatch ack(int32_t partition, int64_t base, int32_t count,
               const std::string& producer, int64_t first_seq) {
    AckedBatch b;
    b.partition = partition;
    b.base_offset = base;
    b.count = count;
    b.producer = producer;
    b.first_seq = first_seq;
    return b;
}

void test_values() {
    CHECK_EQ(MakeValue("lg1-0", 42, 0), std::string("lg1-0:42:"));
    const std::string v = MakeValue("p", 7, 20);
    CHECK_EQ(v.size(), size_t{20});
    CHECK_EQ(v, std::string("p:7:xxxxxxxxxxxxxxxx"));

    std::string producer;
    int64_t seq = -1;
    CHECK(ParseValue(v, &producer, &seq));
    CHECK_EQ(producer, std::string("p"));
    CHECK_EQ(seq, int64_t{7});

    CHECK(!ParseValue("hello", &producer, &seq));
    CHECK(!ParseValue(":1:", &producer, &seq));
    CHECK(!ParseValue("p:x:", &producer, &seq));
    CHECK(!ParseValue("p:-1:", &producer, &seq));
    CHECK(!ParseValue("p:1", &producer, &seq));
}

void test_ack_lines() {
    const AckedBatch a = ack(3, 120, 5, "lg-2", 40);
    const std::string line = FormatAck(a);
    CHECK_EQ(line, std::string("ack 3 120 5 lg-2 40"));
    AckedBatch b;
    CHECK(ParseAck(line, &b));
    CHECK_EQ(b.partition, 3);
    CHECK_EQ(b.base_offset, int64_t{120});
    CHECK_EQ(b.count, 5);
    CHECK_EQ(b.producer, std::string("lg-2"));
    CHECK_EQ(b.first_seq, int64_t{40});

    CHECK(!ParseAck("", &b));
    CHECK(!ParseAck("nak 3 120 5 lg-2 40", &b));
    CHECK(!ParseAck("ack 3 120 0 lg-2 40", &b));    // empty batch
    CHECK(!ParseAck("ack 3 120 5 lg-2", &b));       // too short
    CHECK(!ParseAck("ack 3 120 5 lg-2 40 9", &b));  // too long
    CHECK(!ParseAck("ack 3 12x 5 lg-2 40", &b));
    CHECK(!ParseAck("ack +3 120 5 lg-2 40", &b));  // from_chars takes no '+'
    CHECK(!ParseAck("ack 4294967296 120 5 lg-2 40",
                    &b));  // doesn't fit int32: would wrap to 0
}

void test_clean_run() {
    Verifier v;
    v.AddAck(ack(0, 0, 3, "a", 0));
    v.AddAck(ack(1, 0, 2, "a", 3));
    for (int i = 0; i < 3; ++i) v.AddRecord(0, i, MakeValue("a", i, 10));
    for (int i = 0; i < 2; ++i) v.AddRecord(1, i, MakeValue("a", 3 + i, 10));
    const VerifyReport r = v.Finish();
    CHECK(r.ok());
    CHECK_EQ(r.records_read, int64_t{5});
    CHECK_EQ(r.acked, int64_t{5});
    CHECK_EQ(
        r.lost + r.moved + r.duplicates + r.unacknowledged + r.out_of_order,
        int64_t{0});
}

void test_lost() {
    Verifier v;
    v.AddAck(ack(0, 0, 3, "a", 0));
    v.AddRecord(0, 0, MakeValue("a", 0, 0));
    v.AddRecord(0, 1, MakeValue("a", 1, 0));  // seq 2 is missing
    const VerifyReport r = v.Finish();
    CHECK(!r.ok());
    CHECK_EQ(r.lost, int64_t{1});
    CHECK(!r.examples.empty());
    if (!r.examples.empty())
        CHECK_EQ(r.examples[0].substr(0, 9), std::string("lost: a:2"));
}

void test_duplicate_from_retry_is_allowed() {
    // The first attempt was written but its reply lost; the retry was
    // written again, later, and acknowledged there.
    Verifier v;
    v.AddAck(ack(0, 2, 1, "a", 1));
    v.AddRecord(0, 0, MakeValue("a", 0, 0));
    v.AddRecord(0, 1, MakeValue("a", 1, 0));
    v.AddRecord(0, 2, MakeValue("a", 1, 0));
    const VerifyReport r = v.Finish();
    CHECK(r.ok());
    CHECK_EQ(r.duplicates, int64_t{1});
    CHECK_EQ(r.moved, int64_t{0});  // the acked copy is where it was acked
    CHECK_EQ(r.unacknowledged, int64_t{1});  // seq 0
}

void test_moved() {
    Verifier v;
    v.AddAck(ack(0, 5, 1, "a", 0));
    v.AddRecord(0, 4, MakeValue("a", 0, 0));
    const VerifyReport r = v.Finish();
    CHECK(!r.ok());
    CHECK_EQ(r.moved, int64_t{1});
    CHECK_EQ(r.lost, int64_t{0});
}

void test_out_of_order() {
    Verifier v;
    v.AddRecord(0, 0, MakeValue("a", 0, 0));
    v.AddRecord(0, 1, MakeValue("a", 2, 0));
    v.AddRecord(0, 2, MakeValue("a", 1, 0));  // first copy of 1, after 2
    // Another producer, and another partition, have their own sequences.
    v.AddRecord(0, 3, MakeValue("b", 0, 0));
    v.AddRecord(1, 0, MakeValue("a", 1000, 0));
    v.AddRecord(1, 1,
                MakeValue("a", 3, 0));  // also out of order, in partition 1
    const VerifyReport r = v.Finish();
    CHECK_EQ(r.out_of_order, int64_t{2});
    CHECK(!r.ok());
}

void test_gaps_and_foreign_values() {
    // A failed batch leaves a gap in sequence numbers: fine. Values from
    // other tools are counted and skipped.
    Verifier v;
    v.AddRecord(0, 0, MakeValue("a", 0, 0));
    v.AddRecord(0, 1, "hello from produce");
    v.AddRecord(0, 2, MakeValue("a", 5, 0));
    const VerifyReport r = v.Finish();
    CHECK(r.ok());
    CHECK_EQ(r.foreign, int64_t{1});
    CHECK_EQ(r.records_read, int64_t{3});
}

void test_other_producers_counted_apart() {
    // The topic also holds an earlier run ("old") whose acks weren't given.
    Verifier v;
    v.AddAck(ack(0, 2, 1, "new", 0));
    v.AddRecord(0, 0, MakeValue("old", 0, 0));
    v.AddRecord(0, 1, MakeValue("old", 1, 0));
    v.AddRecord(0, 2, MakeValue("new", 0, 0));
    v.AddRecord(0, 3, MakeValue("new", 1, 0));  // written, reply lost
    const VerifyReport r = v.Finish();
    CHECK(r.ok());
    CHECK_EQ(r.unacknowledged, int64_t{1});
    CHECK_EQ(r.other_producers, int64_t{2});
}

}  // namespace
}  // namespace tributary

int main() {
    tributary::test_values();
    tributary::test_ack_lines();
    tributary::test_clean_run();
    tributary::test_lost();
    tributary::test_duplicate_from_retry_is_allowed();
    tributary::test_moved();
    tributary::test_out_of_order();
    tributary::test_gaps_and_foreign_values();
    tributary::test_other_producers_counted_apart();
    return tributary::ReportResults();
}
