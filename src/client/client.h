/**
 * Client library, used by producers and consumers to talk to brokers.
 *
 * Clients keep a copy of metadata (broker to partition, broker locations), and
 * keep a connection per-broker. Sends each request straight to the partition
 * leader.
 */

#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "common/config.h"
#include "net/socket.h"
#include "protocol/messages.h"
#include "storage/record_batch.h"

namespace tributary {
/**
 * Client for the cluster in its config. Connects lazily.
 */
class Client {
   public:
    explicit Client(ClusterConfig config, std::chrono::milliseconds timeout =
                                              std::chrono::milliseconds(10000));

    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    /**
     * Fetches metadata for every topic from the first broker that answers.
     *
     * Returns false with a message in *error if no brokers respond.
     */
    bool RefreshMetadata(std::string* error = nullptr);

    /** Get the number of partitions in a topic, or -1 if unknown. */
    int32_t PartitionCount(const std::string& topic);

    /**
     * Gets the partition that a key maps to (FNV-1a modulo partition count).
     * Records with no key are spread round-robin.
     *
     * Returns -1 if topic is unknown.
     */
    int32_t PartitionFor(const std::string& topic, const std::string& key);

    /**
     * Appends records to partition as a single batch with the given ack
     * settings.
     */
    ProduceResult Produce(const std::string& topic, int32_t partition,
                          const std::vector<Record>& records,
                          int16_t acks = kAcksAll);

    /**
     * Reads from one partition starting at offset, waiting up to max_wait for
     * data. Decoded records at or after the offset are appended to *records.
     */
    FetchResult Fetch(
        const std::string& topic, int32_t partition, int64_t offset,
        std::vector<Record>* records,
        std::chrono::milliseconds max_wait = std::chrono::milliseconds(500),
        int32_t max_bytes = 1024 * 1024);

   private:
    /** Returns whether the cached metadata knows this partition */
    bool KnownPartition(const std::string& topic, int32_t partition);

    /** Gets the leader of a partition from cached metadata, or -1. */
    int32_t LeaderOf(const std::string& topic, int32_t partition) const;

    /**
     * An open connection to broker_id, connecting if needed.
     */
    Socket* ConnectionTo(int32_t broker_id);

    /**
     * Sends a request to broker_id and waits for response.
     */
    template <typename Req, typename Resp>
    bool CallBroker(int32_t broker_id, const Req& request, Resp* response);

    const ClusterConfig config_;
    const std::chrono::milliseconds timeout_;

    MetadataResponse metadata_;
    bool have_metadata_ = false;
    std::map<int32_t, Socket> connections_;
    int32_t next_correlation_id_ = 1;
    uint32_t round_robin_ = 0;
    size_t metadata_refreshes_ = 0;  // picks the broker to ask first
};

}  // namespace tributary
