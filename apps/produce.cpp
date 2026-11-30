/**
 * Tributary Producer. Sends lines from standard input as records.
 *
 * ./build/bin/produce --config config/single.conf --topic orders
 *      [--partition N] [--key K] [--acks all|1|0]
 *
 * Each input line becomes one record (value = the line). PArtition is
 * --partition if given, or chosen from --key, or round-robin with no key.
 */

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
            "usage: produce --config FILE --topic T [--partition N] [--key K] "
            "[--acks all|1|0]\n");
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
    const std::string key = args.Get("--key");
    Client client(config);
    if (client.PartitionCount(topic) < 0) {
        std::fprintf(stderr,
                     "produce: unknown topic %s (is a broker running?)\n",
                     topic.c_str());
        return 1;
    }

    std::string line;
    while (std::getline(std::cin, line)) {
        const int32_t partition = fixed_partition >= 0
                                      ? static_cast<int32_t>(fixed_partition)
                                      : client.PartitionFor(topic, key);

        Record record;
        record.key = key;
        record.value = line;
        const ProduceResult result =
            client.Produce(topic, partition, {record}, acks);

        if (result.error == ErrorCode::kNone) {
            std::fprintf(stderr, "-> %s-%d offset %lld\n", topic.c_str(),
                         partition, static_cast<long long>(result.base_offset));
        } else {
            std::fprintf(stderr, "-> %s-%d failed: %s\n", topic.c_str(),
                         partition, ErrorName(result.error));
        }
    }
    return 0;
}
