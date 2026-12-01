#include "verify.h"

#include <charconv>
#include <limits>
#include <sstream>
#include <unordered_set>

namespace tributary {
namespace {

// Largest sequence number allowed (40 bits of 1s)
constexpr int64_t kMaxSeq = (int64_t{1} << 40) - 1;
constexpr size_t kMaxExamples = 10;
constexpr int64_t kMaxInt32 = std::numeric_limits<int32_t>::max();

bool ParseInt(const std::string& s, int64_t* out) {
    const char* end = s.data() + s.size();
    const auto r = std::from_chars(s.data(), end, *out);
    return r.ec == std::errc() && r.ptr == end && !s.empty();
}

std::string Where(int32_t partition, int64_t offset) {
    return "partition " + std::to_string(partition) + " offset " +
           std::to_string(offset);
}

}  // namespace

std::string MakeValue(const std::string& producer, int64_t seq, size_t size) {
    std::string v = producer + ":" + std::to_string(seq) + ":";
    if (v.size() < size) {
        v.append(size - v.size(), 'x');
    }
    return v;
}

bool ParseValue(const std::string& value, std::string* producer, int64_t* seq) {
    const size_t first = value.find(':');
    if (first == std::string::npos || first == 0) return false;

    const size_t second = value.find(':', first + 1);
    if (second == std::string::npos) return false;

    if (!ParseInt(value.substr(first + 1, second - first - 1), seq) ||
        *seq < 0) {
        return false;
    }

    *producer = value.substr(0, first);
    return true;
}

std::string FormatAck(const AckedBatch& batch) {
    return "ack " + std::to_string(batch.partition) + " " +
           std::to_string(batch.base_offset) + " " +
           std::to_string(batch.count) + " " + batch.producer + " " +
           std::to_string(batch.first_seq);
}

bool ParseAck(const std::string& line, AckedBatch* batch) {
    std::istringstream in(line);
    std::string word, partition, base, count, first;

    if (!(in >> word >> partition >> base >> count >> batch->producer >>
          first) ||
        word != "ack") {
        return false;
    }

    std::string extra;
    if (in >> extra) return false;

    int64_t p = 0;
    int64_t c = 0;
    if (!ParseInt(partition, &p) || !ParseInt(base, &batch->base_offset) ||
        !ParseInt(count, &c) || !ParseInt(first, &batch->first_seq) || p < 0 ||
        p > kMaxInt32 || c <= 0 || c > kMaxInt32 || batch->base_offset < 0 ||
        batch->first_seq < 0) {
        return false;
    }

    batch->partition = static_cast<int32_t>(p);
    batch->count = static_cast<int32_t>(c);

    return true;
}

uint64_t Verifier::Key(const std::string& producer, int64_t seq) {
    auto it = producer_index_.find(producer);
    if (it == producer_index_.end()) {
        it = producer_index_
                 .emplace(producer,
                          static_cast<uint32_t>(producer_index_.size()))
                 .first;
    }

    return (static_cast<uint64_t>(it->second) << 40) |
           static_cast<uint64_t>(seq & kMaxSeq);
}

void Verifier::Note(std::string example) {
    if (examples_.size() < kMaxExamples) {
        examples_.push_back(std::move(example));
    }
}

void Verifier::AddAck(const AckedBatch& batch) {
    for (int32_t i = 0; i < batch.count; i++) {
        acked_.push_back({Key(batch.producer, batch.first_seq + i),
                          {batch.partition, batch.base_offset + i}});
    }
}

void Verifier::AddRecord(int32_t partition, int64_t offset,
                         const std::string& value) {
    records_read_++;
    std::string producer;
    int64_t seq = 0;

    if (!ParseValue(value, &producer, &seq) || seq > kMaxSeq) {
        foreign_++;
        return;
    }

    const uint64_t key = Key(producer, seq);
    const Location here{partition, offset};

    // Duplicate. Note where it is but don't check its order.
    if (!first_copy_.emplace(key, here).second) {
        extra_copies_.emplace(key, here);
        duplicates_++;
        return;
    }

    const auto order_key =
        std::make_pair(partition, static_cast<uint32_t>(key >> 40));
    auto it = last_seq_.find(order_key);

    if (it != last_seq_.end() && seq < it->second) {
        out_of_order_++;
        Note("out of order: " + producer + ":" + std::to_string(seq) + " at " +
             Where(partition, offset) + " after seq " +
             std::to_string(it->second));
    }
    if (it == last_seq_.end() || seq > it->second) {
        last_seq_[order_key] = seq;
    }
}

VerifyReport Verifier::Finish() const {
    VerifyReport r;
    r.records_read = records_read_;
    r.foreign = foreign_;
    r.duplicates = duplicates_;
    r.out_of_order = out_of_order_;
    r.examples = examples_;
    r.acked = static_cast<int64_t>(acked_.size());

    // Names for examples
    std::vector<std::string> names(producer_index_.size());
    for (const auto& entry : producer_index_) {
        names[entry.second] = entry.first;
    }

    auto name = [&](uint64_t key) {
        return names[key >> 40] + ":" +
               std::to_string(static_cast<int64_t>(key & kMaxSeq));
    };
    auto note = [&](std::string s) {
        if (r.examples.size() < kMaxExamples) {
            r.examples.push_back((std::move(s)));
        }
    };

    std::unordered_set<uint64_t> acked_keys;
    std::unordered_set<uint64_t> acked_producers;
    for (const auto& a : acked_) {
        acked_keys.insert(a.first);
        acked_producers.insert(a.first >> 40);
        const auto first = first_copy_.find(a.first);

        if (first == first_copy_.end()) {
            r.lost++;
            note("lost: " + name(a.first) + " acknowledged at " +
                 Where(a.second.partition, a.second.offset));
            continue;
        }

        bool at_acked_place = first->second.partition == a.second.partition &&
                              first->second.offset == a.second.offset;

        // Took me embarrassingly long to understand how to use equal_range()
        const auto copies = extra_copies_.equal_range(a.first);
        for (auto c = copies.first; c != copies.second && !at_acked_place;
             c++) {
            at_acked_place = c->second.partition == a.second.partition &&
                             c->second.offset == a.second.offset;
        }
        if (!at_acked_place) {
            r.moved++;
            note("moved: " + name(a.first) + " acknowledged at " +
                 Where(a.second.partition, a.second.offset) + " but found at " +
                 Where(first->second.partition, first->second.offset));
        }
    }

    for (const auto& entry : first_copy_) {
        if (acked_keys.count(entry.first) != 0) continue;
        if (acked_producers.count(entry.first >> 40) != 0) {
            r.unacknowledged++;
        } else {
            r.other_producers++;
        }
    }
    return r;
}

}  // namespace tributary
