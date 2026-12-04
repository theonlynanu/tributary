/**
 * Tributary Producer. Sends lines from standard input as records.
 *
 * ./build/bin/produce --config config/single.conf --topic orders
 *      [--partition N] [--key K | --keyed] [--acks all|1|0]
 *
 * Each input line becomes one record (value = the line). With --keyed, the
 * first word of each line is the record's key and the rest its value, so
 * keys can be typed interactively ("alice paid 20"). The partition is
 * --partition if given, otherwise chosen from the key (the same key always
 * goes to the same partition, so one key's records stay in order), or
 * round-robin with no key.
 *
 * Each record's outcome goes to standard error: the partition and offset
 * it was written at, and how long the acknowledgement took (a write made
 * while a leader is failing over waits for the new leader).
 */

#include <chrono>
#include <cstdio>
#include <iostream>
#include <string>

#include "client/client.h"
#include "common/args.h"
#include "common/config.h"

using namespace tributary;

int main(int argc, char** argv) {
    const Args args(argc, argv);

    if (!args.Has("--config") || !args.Has("--topic") ||
        !args.unexpected().empty()) {
        std::fprintf(
            stderr,
            "usage: produce --config FILE --topic T [--partition N] "
            "[--key K | --keyed] [--acks all|1|0]\n");
        return 2;
    }

    ClusterConfig config;
    std::string error;
    if (!LoadClusterConfig(args.Get("--config"), &config, &error)) {
        std::fprintf(stderr, "produce: %s\n", error.c_str());
        return 1;
    }

    const std::string acks_arg = args.Get("--acks", "all");
    const int16_t acks = acks_arg == "all" ? kAcksAll
                         : acks_arg == "1" ? 1
                         : acks_arg == "0" ? 0
                                           : 99;

    int64_t fixed_partition = -1;
    if (acks == 99 || !args.GetInt("--partition", -1, &fixed_partition)) {
        std::fprintf(stderr, "produce: bad --acks or --partition\n");
        return 2;
    }

    const std::string topic = args.Get("--topic");
    const bool keyed = args.Has("--keyed");
    if (keyed && args.Has("--key")) {
        std::fprintf(stderr, "produce: --key and --keyed don't go together\n");
        return 2;
    }
    Client client(config);
    if (client.PartitionCount(topic) < 0) {
        std::fprintf(stderr,
                     "produce: unknown topic %s (is a broker running?)\n",
                     topic.c_str());
        return 1;
    }

    std::string line;
    while (std::getline(std::cin, line)) {
        Record record;
        record.key = args.Get("--key");
        record.value = line;
        if (keyed) {
            // "key rest of the value"; a line of one word is a key alone.
            const size_t space = line.find(' ');
            record.key = line.substr(0, space);
            record.value = space == std::string::npos ? "" : line.substr(space + 1);
            if (record.key.empty()) {
                std::fprintf(stderr, "-> skipped: a --keyed line starts with its key\n");
                continue;
            }
        }
        const int32_t partition = fixed_partition >= 0
                                      ? static_cast<int32_t>(fixed_partition)
                                      : client.PartitionFor(topic, record.key);

        const auto start = std::chrono::steady_clock::now();
        const ProduceResult result =
            client.Produce(topic, partition, {record}, acks);
        const double ms = std::chrono::duration<double, std::milli>(
                              std::chrono::steady_clock::now() - start)
                              .count();

        if (result.error == ErrorCode::kNone) {
            std::fprintf(stderr, "-> %s-%d offset %lld (%.1f ms)\n", topic.c_str(),
                         partition, static_cast<long long>(result.base_offset), ms);
        } else {
            std::fprintf(stderr, "-> %s-%d failed: %s (after %.1f ms)\n", topic.c_str(),
                         partition, ErrorName(result.error), ms);
        }
    }
    return 0;
}
