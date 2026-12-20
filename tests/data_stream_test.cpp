#include <cstdint>
#include <iostream>
#include <map>
#include <string>
#include <vector>

#include <cmw/serialize/data_stream.h>
#include <cmw/serialize/serializable.h>

namespace {

using hnu::cmw::serialize::DataStream;
using hnu::cmw::serialize::Serializable;

struct Message : public Serializable {
    uint64_t sequence = 0;
    std::vector<uint64_t> payload;
    std::string label;
    std::map<int32_t, std::string> metadata;

    SERIALIZE(sequence, payload, label, metadata)
};

bool TestRoundTrip() {
    Message input;
    input.sequence = 42;
    input.payload = {1, 2, 3, 0xFFFFFFFFFFFFFFFFULL};
    input.label = "serialization-regression";
    input.metadata = {{1, "sensor"}, {2, "front"}};

    DataStream stream;
    stream << input;

    Message output;
    return output.unserialize(stream) && stream.remaining() == 0 &&
           output.sequence == input.sequence && output.payload == input.payload &&
           output.label == input.label && output.metadata == input.metadata;
}

bool TestTruncatedScalar() {
    char type = DataStream::UINT64;
    DataStream stream(&type, sizeof(type));
    uint64_t value = 0;
    return !stream.read(value);
}

bool TestEmptyStringAndReuse() {
    DataStream stream;
    stream << std::string{};
    std::string text = "old";
    if (!stream.read(text) || !text.empty() || stream.remaining() != 0) {
        return false;
    }
    stream.clear();
    if (stream.remaining() != 0) {
        return false;
    }
    stream << uint64_t{42};
    uint64_t value = 0;
    return stream.read(value) && value == 42 && stream.remaining() == 0;
}

bool TestTruncatedString() {
    DataStream stream;
    char type = DataStream::STRING;
    stream.write(&type, sizeof(type));
    stream.write(static_cast<int32_t>(128));

    std::string value;
    return !stream.read(value);
}

bool TestNegativeContainerLength() {
    DataStream stream;
    char type = DataStream::VECTOR;
    stream.write(&type, sizeof(type));
    stream.write(static_cast<int32_t>(-1));

    std::vector<uint32_t> value;
    return !stream.read(value);
}

}  // namespace

int main() {
    const struct {
        const char* name;
        bool (*run)();
    } cases[] = {
        {"round trip", TestRoundTrip},
        {"empty string and stream reuse", TestEmptyStringAndReuse},
        {"truncated scalar", TestTruncatedScalar},
        {"truncated string", TestTruncatedString},
        {"negative container length", TestNegativeContainerLength},
    };
    for (const auto& test : cases) {
        if (!test.run()) {
            std::cerr << "DataStream regression failed: " << test.name << '\n';
            return 1;
        }
    }
    return 0;
}

