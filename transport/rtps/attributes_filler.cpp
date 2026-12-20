/**
 * @File Name: attributes_filler.cpp
 * @Author : Timer email:330070781@qq.com
 * @Version : 1.0
 * @Creat Date : 2023-12-06
 */
#include <cmw/transport/rtps/attributes_filler.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <utility>

#include <cmw/transport/qos/qos_profile_conf.h>

namespace hnu {
namespace cmw {
namespace transport {
namespace {

// Resolve SYSTEM_DEFAULT on a fresh ReaderQos or WriterQos. Their defaults
// differ. Derive the RTPS behavior from the exact policies used for discovery.
template <typename RegistrationQos>
bool FillCommon(const std::string& channel_name, const config::QosProfile& qos,
                TopicAttributes& topic, HistoryAttributes& history,
                EndpointAttributes& endpoint, RegistrationQos& registration) {
    if (channel_name.empty() || channel_name.size() > string_255::max_size ||
        channel_name.find('\0') != std::string::npos ||
        qos.depth > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
        return false;
    }

    switch (qos.reliability) {
        case config::RELIABILITY_SYSTEM_DEFAULT:
            break;
        case config::RELIABILITY_RELIABLE:
            registration.m_reliability.kind = RELIABLE_RELIABILITY_QOS;
            break;
        case config::RELIABILITY_BEST_EFFORT:
            registration.m_reliability.kind = BEST_EFFORT_RELIABILITY_QOS;
            break;
        default:
            return false;
    }
    endpoint.reliabilityKind = registration.m_reliability.kind == RELIABLE_RELIABILITY_QOS
                                   ? RELIABLE : BEST_EFFORT;

    switch (qos.durability) {
        case config::DURABILITY_SYSTEM_DEFAULT:
            break;
        case config::DURABILITY_TRANSIENT_LOCAL:
            registration.m_durability.kind = TRANSIENT_LOCAL_DURABILITY_QOS;
            break;
        case config::DURABILITY_VOLATILE:
            registration.m_durability.kind = VOLATILE_DURABILITY_QOS;
            break;
        default:
            return false;
    }
    endpoint.durabilityKind = registration.m_durability.durabilityKind();

    topic.topicName = channel_name;
    topic.topicDataType = "string";
    topic.topicKind = NO_KEY;
    switch (qos.history) {
        case config::HISTORY_SYSTEM_DEFAULT:
            break;
        case config::HISTORY_KEEP_LAST:
            topic.historyQos.kind = KEEP_LAST_HISTORY_QOS;
            break;
        case config::HISTORY_KEEP_ALL:
            topic.historyQos.kind = KEEP_ALL_HISTORY_QOS;
            break;
        default:
            return false;
    }
    if (qos.depth != QosProfileConf::QOS_HISTORY_DEPTH_SYSTEM_DEFAULT) {
        topic.historyQos.depth = static_cast<int32_t>(qos.depth);
    }

    // A NO_KEY topic has one instance. Keep large configured depths consistent
    // with the topic resource limits, without reserving every payload up front.
    auto& limits = topic.resourceLimitsQos;
    limits.max_instances = 1;
    limits.max_samples = topic.historyQos.kind == KEEP_LAST_HISTORY_QOS
                             ? topic.historyQos.depth : -1;
    limits.max_samples_per_instance = limits.max_samples;
    limits.allocated_samples = 1;

    // Start with a growable cache. A reliable volatile writer sets its limit
    // below, once the effective history and endpoint policies are known.
    history.memoryPolicy = PREALLOCATED_WITH_REALLOC_MEMORY_MODE;
    history.payloadMaxSize = qos.msg_size == 0 ? 255u : qos.msg_size;
    history.initialReservedCaches = 1;
    history.maximumReservedCaches = 0;
    return true;
}

}  // namespace

AttributesFiller::AttributesFiller() = default;
AttributesFiller::~AttributesFiller() = default;

bool AttributesFiller::FillInWriterAttr(const std::string& channel_name,
                                        const config::QosProfile& qos,
                                        RtpsWriterAttributes* writer_attr) {
    RtpsWriterAttributes attr;
    if (!writer_attr || !FillCommon(channel_name, qos, attr.Tatt, attr.hatt,
                                    attr.watt.endpoint, attr.Wqos)) {
        return false;
    }
    if (attr.watt.endpoint.reliabilityKind == RELIABLE &&
        attr.Tatt.historyQos.kind == KEEP_LAST_HISTORY_QOS) {
        // A full reliable window must make progress even if no more data is
        // sent. The usual 256-message heartbeat can take several seconds.
        attr.watt.times.heartbeatPeriod = {0, 10 * 1000 * 1000};
        if (attr.watt.endpoint.durabilityKind == VOLATILE) {
            // A full history triggers a piggyback heartbeat even for small
            // samples. The ACK listener frees the slot. Transient writers
            // retain ACKed data and need space to insert before trimming.
            attr.hatt.maximumReservedCaches = attr.Tatt.historyQos.depth;
        }
    } else if (attr.watt.endpoint.reliabilityKind == RELIABLE &&
               qos.mps != QosProfileConf::QOS_MPS_SYSTEM_DEFAULT) {
        // Duration_t uses nanoseconds, not RTPS fractional seconds.
        const uint32_t rate = std::min(1024u, std::max(64u, qos.mps));
        const uint64_t period_ns = 256ULL * 1000000000ULL / rate;
        auto& period = attr.watt.times.heartbeatPeriod;
        period.seconds = static_cast<int32_t>(period_ns / 1000000000ULL);
        period.nanosec = static_cast<uint32_t>(period_ns % 1000000000ULL);
    }
    *writer_attr = std::move(attr);
    return true;
}

bool AttributesFiller::FillInReaderAttr(const std::string& channel_name,
                                        const config::QosProfile& qos,
                                        RtpsReaderAttributes* reader_attr) {
    RtpsReaderAttributes attr;
    if (!reader_attr || !FillCommon(channel_name, qos, attr.Tatt, attr.hatt,
                                    attr.ratt.endpoint, attr.Rqos)) {
        return false;
    }
    if (attr.ratt.endpoint.reliabilityKind == RELIABLE &&
        attr.Tatt.historyQos.kind == KEEP_LAST_HISTORY_QOS) {
        // Avoid adding the default 5 ms response delay to every small window.
        attr.ratt.times.heartbeatResponseDelay = {0, 1000 * 1000};
    }
    *reader_attr = std::move(attr);
    return true;
}

}  // namespace transport
}  // namespace cmw
}  // namespace hnu
