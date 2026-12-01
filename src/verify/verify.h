/**
 * Verifying/validating a topic against what producers are told. Used primarily
 * for the load generator.
 *
 * Load generator writes records with values that name themselves by producer
 * and sequence number. The checker reads partitions and compares, with the
 * following differences:
 *
 *      lost                acknowledged, but not in log        (bug)
 *      moved               acknowledged, but not at offset     (bug)
 *                            the producer was given
 *      out of order        within a partition, producer's      (bug)
 *                            records not in order
 *      duplicates          extra copies (retried after lost)   (allowed for
 *                                                               at-least-once)
 *      unacknowledged      in log, but producer was told it
 *                          failed or did not hear back at all  (allowed)
 */
#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace tributary {

/**
 * Creates the value for record 'seq' by 'producer', padded to 'size' bytes if
 * shorter. 'producer' cannot contain ':' or whitespace.
 */
std::string MakeValue(const std::string& producer, int64_t seq, size_t size);

/**
 * Decodes a value created by MakeValue. Returns false if value is not correctly
 * formed.
 */
bool ParseValue(const std::string& value, std::string* producer, int64_t* seq);

/**
 * An acknowledged batch.
 */
struct AckedBatch {
    int32_t partition = 0;
    int64_t base_offset = 0;
    int32_t count = 0;
    std::string producer;
    int64_t first_seq = 0;
};

/**
 * Assembles the ack line for a batch, without a newline.
 */
std::string FormatAck(const AckedBatch& batch);

/**
 * Parses an ack line. Returns false if line isn't an ack line..
 */
bool ParseAck(const std::string& line, AckedBatch* batch);

/**
 * A report from a verification run.
 */
struct VerifyReport {
    int64_t records_read = 0;  // records found in the log
    int64_t foreign = 0;       // values not made by MakeValue (ignored)
    int64_t acked = 0;         // acknowledged record count
    int64_t lost = 0;
    int64_t moved = 0;
    int64_t out_of_order = 0;
    int64_t duplicates = 0;
    int64_t unacknowledged = 0;   // from producers in the ack files
    int64_t other_producers = 0;  // from producers with no acks given

    std::vector<std::string> examples;  // first few issues

    /**
     * True if nothing happens outside of the system's promises.
     */
    bool ok() const { return lost == 0 && moved == 0 && out_of_order == 0; }
};

/**
 * A verifier for a batch written by the load generator.
 */
class Verifier {
   public:
    /**
     * Adds an acknowledged batch. Can be in any order.
     */
    void AddAck(const AckedBatch& batch);

    /**
     * Adds a record read from the log. Each partition's records must come in
     * offset order. Partitions can interleave.
     */
    void AddRecord(int32_t partition, int64_t offset, const std::string& value);

    /**
     * Compare and generate report.
     */
    VerifyReport Finish() const;

   private:
    struct Location {
        int32_t partition;
        int64_t offset;
    };

    /**
     * Records are identified by (producer, seq) packed into one number.
     *
     * Producer index in top 24 bits, sequence number in low 40.
     */
    uint64_t Key(const std::string& producer, int64_t seq);

    /**
     * Notes an error example in the VerifyReport.
     */
    void Note(std::string example);

    std::unordered_map<std::string, uint32_t> producer_index_;
    std::unordered_map<uint64_t, Location> first_copy_;
    std::unordered_multimap<uint64_t, Location> extra_copies_;
    std::vector<std::pair<uint64_t, Location>> acked_;

    // Highest seq seen per (partition, producer)
    std::map<std::pair<int32_t, uint32_t>, int64_t> last_seq_;

    int64_t records_read_ = 0;
    int64_t foreign_ = 0;
    int64_t duplicates_ = 0;
    int64_t out_of_order_ = 0;
    std::vector<std::string> examples_;
};

}  // namespace tributary
