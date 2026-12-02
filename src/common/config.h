/**
 * Cluster and topic configuration.
 *
 * Programs take --config <file>, which define where controllers and brokers
 * are, where data lives, what topics exist, and other tuning stuff.
 *
 * Cluster file example:
 *
 *   controller  <host> <port>          exactly one
 *   broker      <id> <host> <port>     one or more; ids are positive and unique
 *   data_dir    <path>            required; each broker uses <path>/broker-<id>
 *   topics      <path>            required; relative to this file's directory
 *   set         <key> <value>     optional tuning settings, read by programs
 *
 * Topic file format (one topic per line):
 *
 *   <name> <partition> <replication_factor>
 */
#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace tributary {

/**
 * A program's network address and broker id for the controller
 */
struct NodeAddress {
    int32_t id = 0;
    std::string host;
    uint16_t port = 0;
};

/**
 * Topic's name, current number of partitions, and how many replicas each
 * partition should keep.
 */
struct TopicConfig {
    std::string name;
    int32_t partitions = 0;
    int32_t replication_factor = 0;
};

struct ClusterConfig {
    NodeAddress controller;
    std::vector<NodeAddress> brokers;  // sorted by id
    std::string data_dir;              // environment variables expanded
    std::string topics_file;           // as resolved by LoadClusterConfig
    std::vector<TopicConfig> topics;
    std::map<std::string, std::string> settings;  // from `set` lines

    /**
     * The broker with id, or nullptr if there is none.
     */
    const NodeAddress* FindBroker(int32_t id) const;

    /**
     * The topic with given name, or nullptr if there is none.
     */
    const TopicConfig* FindTopic(const std::string& name) const;

    /**
     * Where broker with id keeps its data: <data_dir>/broker-<id>.
     */
    std::string BrokerDataDir(int32_t id) const;

    /**
     * Where broker with id keeps a given partition's log:
     * <data_dir>/broker-<id>/<topic>-<partition>.
     */
    std::string PartitionDir(int32_t id, const std::string& topic,
                             int32_t partition) const;

    /**
     * Reads setting with key as an integer into *out, or fallback if the
     * key isn't set.
     *
     * Returns false with a message in *error, if the
     * setting is present but isn't a whole number. Programs read all their
     * settings at startup and exit on false, so a typo can't go unnoticed.
     */
    bool GetInt(const std::string& key, int64_t fallback, int64_t* out,
                std::string* error) const;

    /**
     * Reads setting 'key' as true/false (also accepts 1/0, yes/no, on/off).
     * Same contract as GetInt.
     */
    bool GetBool(const std::string& key, bool fallback, bool* out,
                 std::string* error) const;

    /**
     * Reads setting `key` as a whole number of milliseconds.
     * Same contract as GetInt; negative values are rejected.
     */
    bool GetMillis(const std::string& key, std::chrono::milliseconds fallback,
                   std::chrono::milliseconds* out, std::string* error) const;
};

/**
 * Parses the text of a cluster file into *out. Topics are not loaded and
 * topics_file is left as written.
 *
 * On failure returns false with a message naming the line, such as "line 4:
 * broker id 2 appears twice".
 */
bool ParseClusterConfig(const std::string& text, ClusterConfig* out,
                        std::string* error);

/**
 * Parses the text of a topics file into *out. Names may use letters, digits,
 * '.', '_' and '-' (they become directory names). Same error contract as
 * ParseClusterConfig.
 */
bool ParseTopics(const std::string& text, std::vector<TopicConfig>* out,
                 std::string* error);

/**
 * Reads the cluster file at path and the topics file it names, and checks
 * that every topic's replication factor is at most the number of brokers.
 * This is what programs call for --config.
 */
bool LoadClusterConfig(const std::string& path, ClusterConfig* out,
                       std::string* error);

/**
 * 32-bit hash (FNV-1a) of everything the node must agree on: controller id,
 * each broker's (id, host, port), each topic's (name, partition count,
 * replication factor).
 *
 * Brokers send it when registering with the controller to ensure proper
 * configuration before registration.
 */
uint32_t ConfigFingerprint(const ClusterConfig& config);

/**
 * Replaces $NAME and ${NAME} in 'in' with environment variable values.
 * Returns false, naming the variable, if one isn't set.
 */
bool ExpandEnv(const std::string& in, std::string* out, std::string* error);

}  // namespace tributary
