/**
 * Tributary Checker. Reads a topic back and holds it against what loadgen was
 * told.
 *
 *      ./build/bin/checker --config FILE --topic T --acks FILE[,FILE...]
 *
 * Reads every partition from offset 0 up to high watermark, and every acks file
 * that loadgen wrote, then validates and reports.
 *
 * Exit statuses:
 *
 *      0 - no lost, moved, or out-of-order writes (allows duplicates and
 *          unacknowledged batches)
 *      1 - batch was lost, moved, or written out of order
 *      2 - check could not be done (bad arguments, I/O issue, couldn't reach
 *          cluster, etc)
 *
 */
#include <chrono>
#include <cstdio>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "client/client.h"
#include "common/args.h"
#include "common/config.h"
#include "verify/verify.h"

using namespace tributary;

namespace {

/**
 * Splits a CSV line into its values.
 */
std::vector<std::string> SplitCommas(const std::string& s) {
    std::vector<std::string> out;
    std::stringstream in(s);
    std::string item;
    while (std::getline(in, item, ',')) {
        if (!item.empty()) out.push_back(item);
    }
    return out;
}

int Fail(const std::string& message) {
    std::fprintf(stderr, "checker: %s\n", message.c_str());
    return 2;
}

}  // namespace

int main(int argc, char** argv) {
    // Argument parsing
    const Args args(argc, argv);
    if (!args.Has("--config") || !args.Has("--topic") || !args.Has("--acks") ||
        !args.unexpected().empty()) {
        std::fprintf(
            stderr,
            "usage: checker --config FILE --topic T --acks FILE[,FILE...]\n");
        return 2;
    }
    ClusterConfig config;
    std::string error;
    if (!LoadClusterConfig(args.Get("--config"), &config, &error))
        return Fail(error);
    const std::string topic = args.Get("--topic");

    Verifier verifier;

    // Retrieve what producers were told
    int64_t ack_lines = 0;
    for (const std::string& path : SplitCommas(args.Get("--acks"))) {
        std::ifstream in(path);
        if (!in) return Fail("cannot read " + path);
        std::string line;
        int64_t number = 0;
        while (std::getline(in, line)) {
            ++number;
            if (line.empty()) continue;
            AckedBatch batch;
            if (!ParseAck(line, &batch)) {
                return Fail(path + ":" + std::to_string(number) +
                            ": not an ack line");
            }
            verifier.AddAck(batch);
            ++ack_lines;
        }
    }

    // Read logs up to each partition's high watermark.
    Client client(config);
    const int32_t partitions = client.PartitionCount(topic);
    if (partitions <= 0)
        return Fail("unknown topic " + topic + " (is the cluster running?)");

    for (int32_t p = 0; p < partitions; ++p) {
        int64_t offset = 0;
        int failures = 0;
        while (true) {
            std::vector<Record> records;
            const FetchResult r =
                client.Fetch(topic, p, offset, &records,
                             std::chrono::milliseconds(0), 4 * 1024 * 1024);
            if (r.error != ErrorCode::kNone) {
                // A leader may be moving (milestone 3); give it a moment.
                if (++failures > 20) {
                    return Fail(topic + "-" + std::to_string(p) + ": " +
                                ErrorName(r.error));
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(250));
                continue;
            }
            failures = 0;
            for (const Record& rec : records) {
                verifier.AddRecord(p, rec.offset, rec.value);
                offset = rec.offset + 1;
            }
            if (records.empty() || offset >= r.high_watermark) break;
        }
        std::fprintf(stderr, "checker: %s-%d read up to offset %lld\n",
                     topic.c_str(), p, static_cast<long long>(offset));
    }

    // Compare
    const VerifyReport r = verifier.Finish();
    for (const std::string& e : r.examples)
        std::fprintf(stderr, "checker: %s\n", e.c_str());
    std::fprintf(
        stderr,
        "checker: %s: %lld records read, %lld acknowledged; lost %lld, moved "
        "%lld, "
        "out of order %lld; duplicates %lld, unacknowledged %lld; "
        "other producers %lld, foreign %lld\n",
        r.ok() ? "PASS" : "FAIL", static_cast<long long>(r.records_read),
        static_cast<long long>(r.acked), static_cast<long long>(r.lost),
        static_cast<long long>(r.moved), static_cast<long long>(r.out_of_order),
        static_cast<long long>(r.duplicates),
        static_cast<long long>(r.unacknowledged),
        static_cast<long long>(r.other_producers),
        static_cast<long long>(r.foreign));
    std::printf(
        "{\"topic\":\"%s\",\"ok\":%s,\"records_read\":%lld,\"acked\":%lld,"
        "\"lost\":%lld,"
        "\"moved\":%lld,\"out_of_order\":%lld,\"duplicates\":%lld,"
        "\"unacknowledged\":%lld,"
        "\"other_producers\":%lld,\"foreign\":%lld,\"ack_lines\":%lld}\n",
        topic.c_str(), r.ok() ? "true" : "false",
        static_cast<long long>(r.records_read), static_cast<long long>(r.acked),
        static_cast<long long>(r.lost), static_cast<long long>(r.moved),
        static_cast<long long>(r.out_of_order),
        static_cast<long long>(r.duplicates),
        static_cast<long long>(r.unacknowledged),
        static_cast<long long>(r.other_producers),
        static_cast<long long>(r.foreign), static_cast<long long>(ack_lines));
    return r.ok() ? 0 : 1;
}
