/* Copyright 2026 - 2026 wzycc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License. */
#pragma once
#define SPDLOG_ACTIVE_LEVEL SPDLOG_LOGGER_TRACE

#include "core/collector_type.h"
#include "core/output_record.h"
#include "icollector.h"
#include <spdlog/spdlog.h>
#include <chrono>
#include <cstdint>
#include <string>
#include <vector>
#include <unordered_map>

enum class IPVer : uint8_t { V4 = 4, V6 = 6 };
enum class L4Proto : uint8_t { TCP = 6, UDP = 17 };
enum class TcpState : uint8_t {
    UNKNOWN = 0,
    ESTABLISHED, SYN_SENT, SYN_RECV, FIN_WAIT1, FIN_WAIT2,
    TIME_WAIT, CLOSE, CLOSE_WAIT, LAST_ACK, LISTEN, CLOSING
};

struct Endpoint {
    IPVer   ver   = IPVer::V4;
    std::string addr;          // 文本形式，V6 带 []
    uint16_t    port = 0;
};

struct Connection {
    bool summary = false;
    //储存用hash
    size_t hash = 0;
    //内容
    L4Proto     proto = L4Proto::TCP;
    TcpState    state = TcpState::UNKNOWN;
    Endpoint    local;
    Endpoint    peer;
    uint32_t    recv_q = 0;            //缓存大小，单位是字节
    uint32_t    send_q = 0;            //缓存大小，单位是字节
    uint64_t    sent = 0;              // tcpi_bytes_sent
    uint64_t    recv = 0;              // tcpi_bytes_received
    double      send_rate = 0;
    double      recv_rate = 0;
    uint64_t    delivery_rate = 0;     // tcpi_delivery_rate (byte/s)
    uint32_t    uid    = static_cast<uint32_t>(-1);
    uint64_t    inode  = 0;            // socket inode
    uint32_t    fd      = 0;           // 对应 /proc/<pid>/fd/<fd>
    /* 以下仅 TCP 有效 */
    uint32_t    retrans    = 0;          // 重传次数
    uint32_t    rto        = 0;          // retrans timeout
    uint32_t    rtt        = 0;          // smoothed RTT (us)
    uint32_t    rtt_var    = 0;          // RTT variance
    std::string identity_quality = "unknown";
    std::string baseline_state = "unknown";
    std::string state_transition = "unknown";
};

struct NetInfo{
    pid_t pid;
    std::vector<Connection>     connections;
    std::string namespace_key;
    uint64_t observed_begin_ns = 0;
    uint64_t observed_end_ns = 0;
    std::string data_quality = "unknown";
};

class NetUsageCollector : public IPeriodicJobCollector{
public:
    bool init(const nlohmann::json& cfg, CollectorInitContext& context) override;
    CollectOutcome collect(const Job& job, OutputContext& output) override;
    void deinit() noexcept override;
    std::vector<OutputChannel> output_channels() const override;
    std::vector<NetInfo> sample_job(const Job& job);
    nlohmann::json to_document(const std::vector<NetInfo>& infos) const;
    std::string to_text(const std::vector<NetInfo>& infos) const;
    MetricBatch to_metrics(const std::vector<NetInfo>& infos) const;

    static size_t ConnectionHash(const Connection& c);

private:
    void init_netlink();
    int query_single_tcp(Connection& conn); //使用netlink机制查询
    int netlink_fd = -1;
    bool netlink_inited = false;
    bool netlink_requested = false;
    uint32_t query_sequence = 0;

    friend struct NetUsageCollectorTestAccess;

    static double SafeRate(uint64_t current, uint64_t previous, double seconds);
    void prune_stale_connection_states(const std::chrono::steady_clock::time_point& now);

    struct connection_state{
        std::chrono::steady_clock::time_point last_time{};
        uint64_t  sent{};      // tcpi_bytes_sent
        uint64_t  recv{};      // tcpi_bytes_received
        uint64_t  delivery_rate{};  // tcpi_delivery_rate (byte/s)
        TcpState state = TcpState::UNKNOWN;
        bool observed = false;
    };
    std::unordered_map<size_t, connection_state> connection_state_dict;
    std::chrono::steady_clock::time_point last_prune_{};
    bool summary = false;
};
