/**
 * Tributary Consumer. Prints records from a topic as they arrive.
 *
 * ./build/bin/consume --config config/single.conf --topic orders
 *      [--partition N] [--from-end]
 *
 * Reads every partition (or just --partition N) from the beginning, or fro the
 current end with --from-end, and keeps polling for new records.
 */

#include <cstdio>
#include <string>
#include <vector>

#include "client/client.h"
#include "common/args.h"
#include "common/config.h"

using namespace tributary;

int main(int argc, char** argv) {
    const Args args(argc, argv);

    if (!args.Has("--topic") || !args.unexpected().empty()) {
        std::fprintf(stderr,
                     "usage: consume --config FILE --topic T [--partition N] "
                     "[--from-end]\n");
        return 2;
    }

    ClusterConfig config;
    std::string error;

    if (!LoadClusterConfig(args.Get("--config"), &config, &error)) {
        std::fprintf(stderr, "consume: %s\n", error.c_str());
        return 1;
    }

    const std::string topic = args.Get("--topic");
    Client client(config);
    const int32_t count = client.PartitionCount(topic);
    if (count < 0) {
        std::fprintf(stderr,
                     "consume: unknown topic %s (is a broker running?)\n",
                     topic.c_str());
        return 1;
    }

    int64_t only = -1;
    if (!args.GetInt("--partition", -1, &only) || only >= count) {
        std::fprintf(stderr, "consume: bad --partition\n");
        return 2;
    }

    // Next offset to read, per partition
    std::vector<int32_t> partitions;
    for (int32_t p = 0; p < count; p++) {
        if (only < 0 || p == only) partitions.push_back(p);
    }
    std::vector<int64_t> next(static_cast<size_t>(count), 0);

    if (args.Has("--from-end")) {
        for (int32_t p : partitions) {
            std::vector<Record> ignored;
            const FetchResult r = client.Fetch(topic, p, 0, &ignored,
                                               std::chrono::milliseconds(0), 1);
            next[static_cast<size_t>(p)] = r.high_watermark;
        }
    }

    // With one partition, wait for new data. With several, wait briefly so
    // quiet partitions don't hold up others
    const auto wait =
        std::chrono::milliseconds(partitions.size() == 1 ? 500 : 50);

    while (true) {
        for (int32_t p : partitions) {
            int64_t& offset = next[static_cast<size_t>(p)];
            std::vector<Record> records;
            const FetchResult r =
                client.Fetch(topic, p, offset, &records, wait);

            if (r.error == ErrorCode::kOffsetOutOfRange) {
                offset = r.log_start_offset;  // fell off start, start again
                continue;
            }
            if (r.error != ErrorCode::kNone) {
                std::fprintf(stderr, "consume: %s-%d: %s\n", topic.c_str(), p,
                             ErrorName(r.error));
                continue;
            }

            for (const Record& rec : records) {
                std::printf(
                    "%d %lld %s %s\n", p, static_cast<long long>(rec.offset),
                    rec.key.empty() ? "-" : rec.key.c_str(), rec.value.c_str());
                offset = rec.offset + 1;
            }
            std::fflush(stdout);
        }
    }
}
