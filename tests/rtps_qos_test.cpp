#include <cstdint>
#include <iostream>
#include <limits>
#include <string>

#include <cmw/transport/qos/qos_profile_conf.h>
#include <cmw/transport/rtps/attributes_filler.h>

namespace {

namespace config = hnu::cmw::config;
using hnu::cmw::transport::AttributesFiller;
using hnu::cmw::transport::QosProfileConf;
using hnu::cmw::transport::RtpsReaderAttributes;
using hnu::cmw::transport::RtpsWriterAttributes;

// Keep the checks and the calls under test active with -DNDEBUG.
#define CHECK(condition)                                                        \
    do {                                                                        \
        if (!(condition)) {                                                     \
            std::cerr << __FILE__ << ':' << __LINE__ << " failed " #condition   \
                      << '\n';                                                  \
            return false;                                                       \
        }                                                                       \
    } while (false)

constexpr char kTopic[] = "/cmw/test/qos";

template <typename Qos>
bool CheckEndpoint(const config::QosProfile& profile, const Qos& registration,
                   const EndpointAttributes& endpoint) {
    const Qos defaults;
    const auto reliability = profile.reliability == config::RELIABILITY_SYSTEM_DEFAULT
        ? defaults.m_reliability.kind
        : (profile.reliability == config::RELIABILITY_RELIABLE
               ? RELIABLE_RELIABILITY_QOS : BEST_EFFORT_RELIABILITY_QOS);
    const auto durability = profile.durability == config::DURABILITY_SYSTEM_DEFAULT
        ? defaults.m_durability.kind
        : (profile.durability == config::DURABILITY_TRANSIENT_LOCAL
               ? TRANSIENT_LOCAL_DURABILITY_QOS : VOLATILE_DURABILITY_QOS);
    CHECK(registration.m_reliability.kind == reliability);
    CHECK(registration.m_durability.kind == durability);
    CHECK(endpoint.reliabilityKind ==
          (reliability == RELIABLE_RELIABILITY_QOS ? RELIABLE : BEST_EFFORT));
    CHECK(endpoint.durabilityKind ==
          (durability == TRANSIENT_LOCAL_DURABILITY_QOS ? TRANSIENT_LOCAL : VOLATILE));
    return true;
}

bool CheckProfile(const config::QosProfile& profile) {
    RtpsWriterAttributes writer;
    RtpsReaderAttributes reader;
    CHECK(AttributesFiller::FillInWriterAttr(kTopic, profile, &writer));
    CHECK(AttributesFiller::FillInReaderAttr(kTopic, profile, &reader));
    CHECK(CheckEndpoint(profile, writer.Wqos, writer.watt.endpoint));
    CHECK(CheckEndpoint(profile, reader.Rqos, reader.ratt.endpoint));
    CHECK(writer.Tatt == reader.Tatt);
    CHECK(writer.Tatt.topicName == kTopic);
    CHECK(writer.Tatt.historyQos.kind == (profile.history == config::HISTORY_KEEP_ALL
                                            ? KEEP_ALL_HISTORY_QOS : KEEP_LAST_HISTORY_QOS));
    CHECK(writer.Tatt.historyQos.depth ==
          (profile.depth == 0 ? HistoryQosPolicy{}.depth : static_cast<int32_t>(profile.depth)));
    CHECK(writer.Tatt.checkQos() && reader.Tatt.checkQos());
    for (const auto* history : {&writer.hatt, &reader.hatt}) {
        CHECK(history->memoryPolicy == PREALLOCATED_WITH_REALLOC_MEMORY_MODE);
        CHECK(history->payloadMaxSize == (profile.msg_size ? profile.msg_size : 255u));
        CHECK(history->initialReservedCaches == 1);
    }
    const bool bounded = writer.Tatt.historyQos.kind == KEEP_LAST_HISTORY_QOS;
    const bool release_on_ack = writer.watt.endpoint.reliabilityKind == RELIABLE &&
                                writer.watt.endpoint.durabilityKind == VOLATILE;
    CHECK(writer.hatt.maximumReservedCaches ==
          (bounded && release_on_ack ? writer.Tatt.historyQos.depth : 0));
    CHECK(reader.hatt.maximumReservedCaches == 0);
    return true;
}

bool CheckProfiles() {
    for (const auto* preset : {&QosProfileConf::QOS_PROFILE_DEFAULT,
                               &QosProfileConf::QOS_PROFILE_SENSOR_DATA,
                               &QosProfileConf::QOS_PROFILE_PARAMETERS,
                               &QosProfileConf::QOS_PROFILE_SERVICES_DEFAULT,
                               &QosProfileConf::QOS_PROFILE_PARAM_EVENT,
                               &QosProfileConf::QOS_PROFILE_SYSTEM_DEFAULT,
                               &QosProfileConf::QOS_PROFILE_TF_STATIC,
                               &QosProfileConf::QOS_PROFILE_TOPO_CHANGE}) {
        CHECK(CheckProfile(*preset));
    }
    config::QosProfile profile;
    profile.reliability = config::RELIABILITY_SYSTEM_DEFAULT;
    profile.durability = config::DURABILITY_SYSTEM_DEFAULT;
    profile.history = config::HISTORY_SYSTEM_DEFAULT;
    profile.depth = 0;
    profile.msg_size = 4096;
    CHECK(CheckProfile(profile));

    profile.reliability = config::RELIABILITY_BEST_EFFORT;
    profile.durability = config::DURABILITY_TRANSIENT_LOCAL;
    profile.depth = std::numeric_limits<int32_t>::max();
    profile.msg_size = std::numeric_limits<uint32_t>::max();
    CHECK(CheckProfile(profile));
    return true;
}

bool CheckHeartbeat() {
    config::QosProfile profile;
    RtpsWriterAttributes writer;
    RtpsReaderAttributes reader;
    const auto original = writer.watt.times.heartbeatPeriod;
    const auto original_response = reader.ratt.times.heartbeatResponseDelay;
    for (uint32_t mps : {0u, 3u, 1000u}) {
        profile.mps = mps;
        CHECK(AttributesFiller::FillInWriterAttr(kTopic, profile, &writer));
        CHECK(AttributesFiller::FillInReaderAttr(kTopic, profile, &reader));
        CHECK(writer.watt.times.heartbeatPeriod == Duration_t(0, 10000000));
        CHECK(reader.ratt.times.heartbeatResponseDelay == Duration_t(0, 1000000));
    }

    // KEEP_ALL does not wait for a free slot. Retain its rate-based heartbeat.
    profile.history = config::HISTORY_KEEP_ALL;
    CHECK(AttributesFiller::FillInReaderAttr(kTopic, profile, &reader));
    CHECK(reader.ratt.times.heartbeatResponseDelay == original_response);
    const struct {
        uint32_t mps;
        uint64_t expected_ns;
    } cases[] = {
        {1, 4000000000ULL}, {100, 2560000000ULL},
        {512, 500000000ULL}, {2048, 250000000ULL},
    };
    for (const auto& test : cases) {
        profile.mps = test.mps;
        CHECK(AttributesFiller::FillInWriterAttr(kTopic, profile, &writer));
        const auto& period = writer.watt.times.heartbeatPeriod;
        CHECK(period.nanosec < 1000000000u);
        const uint64_t ns = period.seconds * 1000000000ULL + period.nanosec;
        CHECK(ns == test.expected_ns);
    }
    profile.mps = 0;
    CHECK(AttributesFiller::FillInWriterAttr(kTopic, profile, &writer));
    CHECK(writer.watt.times.heartbeatPeriod == original);
    profile.history = config::HISTORY_KEEP_LAST;
    profile.reliability = config::RELIABILITY_BEST_EFFORT;
    profile.mps = 512;
    CHECK(AttributesFiller::FillInWriterAttr(kTopic, profile, &writer));
    CHECK(writer.watt.times.heartbeatPeriod == original);
    CHECK(AttributesFiller::FillInReaderAttr(kTopic, profile, &reader));
    CHECK(reader.ratt.times.heartbeatResponseDelay == original_response);
    return true;
}

bool Rejects(const config::QosProfile& profile, const std::string& topic = kTopic) {
    RtpsReaderAttributes reader;
    RtpsWriterAttributes writer;
    return !AttributesFiller::FillInReaderAttr(topic, profile, &reader) &&
           !AttributesFiller::FillInWriterAttr(topic, profile, &writer);
}

bool CheckInvalidInputs() {
    config::QosProfile profile;
    CHECK(!AttributesFiller::FillInReaderAttr(kTopic, profile, nullptr));
    CHECK(!AttributesFiller::FillInWriterAttr(kTopic, profile, nullptr));
    CHECK(Rejects(profile, ""));
    CHECK(Rejects(profile, std::string(256, 'a')));
    CHECK(Rejects(profile, std::string("a\0b", 3)));
    profile.depth = std::numeric_limits<uint32_t>::max();
    CHECK(Rejects(profile));
    profile = {};
    profile.history = static_cast<config::QosHistoryPolicy>(3);
    CHECK(Rejects(profile));
    profile = {};
    profile.reliability = static_cast<config::QosReliabilityPolicy>(3);
    CHECK(Rejects(profile));
    profile = {};
    profile.durability = static_cast<config::QosDurabilityPolicy>(3);
    CHECK(Rejects(profile));
    return true;
}

}  // namespace

int main() {
    return CheckProfiles() && CheckHeartbeat() && CheckInvalidInputs() ? 0 : 1;
}
