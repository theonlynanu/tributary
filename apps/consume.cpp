/**
 * Tributary Consumer. Prints records from a topic as they arrive.
 *
 * ./build/bin/consume --config config/single.conf --topic orders
 *      [--partition N] [--offset N | --from-end] [--count N] [--to-end]
 *
 * Reads every partition (or just --partition N) from the beginning, from
 * offset N (--offset), or from the current end (--from-end), and keeps
 * polling for new records. Stops after N records with --count, or with
 * --to-end once it has read everything that was committed when it started.
 *
 * Each record is printed as "PARTITION OFFSET KEY VALUE" (KEY "-" if none).
 * Only committed records (below the high watermark) are ever returned.
 */

#include <algorithm>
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
                     "[--offset N | --from-end] [--count N] [--to-end]\n");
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
    int64_t start = 0, limit = -1;
    if (!args.GetInt("--offset", 0, &start) || start < 0 ||
        !args.GetInt("--count", -1, &limit) ||
        (args.Has("--count") && limit < 1) ||
        (args.Has("--offset") && args.Has("--from-end"))) {
        std::fprintf(stderr, "consume: bad --offset, --count or --from-end\n");
        return 2;
    }
    std::vector<int64_t> next(static_cast<size_t>(count), start);

    // Each partition's high watermark now: where --from-end starts, and
    // where --to-end stops.
    std::vector<int64_t> end(static_cast<size_t>(count), -1);
    if (args.Has("--from-end") || args.Has("--to-end")) {
        for (int32_t p : partitions) {
            std::vector<Record> ignored;
            const FetchResult r = client.Fetch(topic, p, 0, &ignored,
                                               std::chrono::milliseconds(0), 1);
            if (args.Has("--from-end"))
                next[static_cast<size_t>(p)] = r.high_watermark;
            if (args.Has("--to-end"))
                end[static_cast<size_t>(p)] = r.high_watermark;
        }
    }
    const bool to_end = args.Has("--to-end");
    int64_t printed = 0;
    // Whether partition p has nothing left to read for --to-end.
    auto done = [&](int32_t p) {
        return to_end &&
               next[static_cast<size_t>(p)] >= end[static_cast<size_t>(p)];
    };

    // With one partition, wait for new data. With several, wait briefly so
    // quiet partitions don't hold up others
    const auto wait =
        std::chrono::milliseconds(partitions.size() == 1 ? 500 : 50);

    while (true) {
        if (to_end && std::all_of(partitions.begin(), partitions.end(), done))
            return 0;
        for (int32_t p : partitions) {
            if (done(p)) continue;
            int64_t& offset = next[static_cast<size_t>(p)];
            std::vector<Record> records;
            const FetchResult r =
                client.Fetch(topic, p, offset, &records, wait);

            if (r.error == ErrorCode::kOffsetOutOfRange) {
                // If past the end, wait for new records. If before the start,
                // start at the right place.
                offset = offset > r.high_watermark ? r.high_watermark
                                                   : r.log_start_offset;
                continue;
            }
            if (r.error != ErrorCode::kNone) {
                std::fprintf(stderr, "consume: %s-%d: %s\n", topic.c_str(), p,
                             ErrorName(r.error));
                continue;
            }

            for (const Record& rec : records) {
                if (to_end && rec.offset >= end[static_cast<size_t>(p)]) break;
                std::printf(
                    "%d %lld %s %s\n", p, static_cast<long long>(rec.offset),
                    rec.key.empty() ? "-" : rec.key.c_str(), rec.value.c_str());
                offset = rec.offset + 1;
                if (limit > 0 && ++printed >= limit) {
                    std::fflush(stdout);
                    return 0;
                }
            }
            std::fflush(stdout);
        }
    }
}
