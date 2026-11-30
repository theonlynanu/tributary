/**
 * Which brokers hold which partition.
 *
 * Replicas are placed by rotation. Partition p of the topic at index t in
 * topics.conf goes on the brokers at (t + p), (t + p + 1), etc. The first is
 * the partition leader.
 */

#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "common/config.h"

namespace tributary {

/**
 * The broker ids holding the given partition of the given topic, with preferred
 * leader first.
 *
 * Returns an empty vector if the topic or partition doesn't exist.
 */
std::vector<int32_t> ReplicasFor(const ClusterConfig& config,
                                 const std::string& topic, int32_t partition);

}  // namespace tributary
