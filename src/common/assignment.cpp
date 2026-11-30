#include "common/assignment.h"

namespace tributary {

std::vector<int32_t> ReplicasFor(const ClusterConfig& config,
                                 const std::string& topic, int32_t partition) {
    for (size_t t = 0; t < config.topics.size(); t++) {
        const TopicConfig& tc = config.topics[t];

        if (tc.name != topic) continue;

        if (partition < 0 || partition >= tc.partitions) return {};

        const size_t n = config.brokers.size();
        std::vector<int32_t> replicas;

        for (int32_t i = 0; i < tc.replication_factor; i++) {
            const size_t pos =
                (t + static_cast<size_t>(partition) + static_cast<size_t>(i)) %
                n;

            replicas.push_back(config.brokers[pos].id);
        }
        return replicas;
    }
    return {};
}

}  // namespace tributary
