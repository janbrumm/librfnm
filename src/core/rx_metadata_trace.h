#pragma once

// Optional host-only RX metadata recorder. No payload, protocol, public header,
// alignment policy or timeout changes. Enabled only by RFNM_RX_TRACE=<csv path>.
// Keep the first 256 and last N events in memory; write only after stop/failure.
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>
#include <vector>

namespace rfnm { namespace rx_metadata_trace {

struct event {
    uint64_t seq = 0, host_us = 0;
    const char *stage = "";
    int channel = -1;
    uint32_t adc_id = UINT32_MAX;
    uint64_t usb_cc = 0;
    uint32_t phytimer = 0, elem_cnt = 0, rx_flags = 0, remaining = 0;
    uint64_t head_tick = 0, end_tick = 0, anchor_tick = 0, skip_samples = 0;
    uint64_t r_num = 0, r_den = 0;
    uint32_t timing_epoch = 0;
    uint64_t tick_hz = 0, pass = 0, expected_cc = 0;
    int result = 0;
};

template<class Packet>
inline event packet(const char *stage, int channel, const Packet *buf,
                    uint32_t remaining = 0) {
    event e;
    e.stage = stage;
    e.channel = channel;
    if (buf) {
        e.adc_id = buf->adc_id;
        e.usb_cc = buf->usb_cc;
        e.phytimer = buf->phytimer;
        e.elem_cnt = buf->elem_cnt;
        e.rx_flags = buf->rx_flags;
    }
    e.remaining = remaining;
    return e;
}

class recorder {
public:
    std::string path;
    std::mutex lock;
    std::vector<event> first, tail;
    uint64_t seen = 0, tail_written = 0;
    static constexpr size_t first_capacity = 256;

    recorder() {
        const char *p = std::getenv("RFNM_RX_TRACE");
        if (!p || !*p) return;
        try {
            path = p;
            size_t capacity = 65536;
            const char *limit = std::getenv("RFNM_RX_TRACE_CAPACITY");
            if (limit && *limit) {
                char *end = nullptr;
                errno = 0;
                unsigned long long n = std::strtoull(limit, &end, 10);
                if (!errno && end && !*end && n > 0 && n <= 1048576)
                    capacity = static_cast<size_t>(n);
                else
                    std::fputs("RFNM RX trace: invalid capacity; using 65536\n", stderr);
            }
            first.reserve(first_capacity);
            tail.resize(capacity);
            std::fprintf(stderr, "RFNM RX metadata trace enabled: %s (first 256 + last %zu events)\n",
                         path.c_str(), capacity);
        } catch (...) {
            path.clear();
            std::fputs("RFNM RX trace: allocation failed; tracing disabled\n", stderr);
        }
    }

    static void write_row(FILE *f, const event &e) {
        std::fprintf(f,
            "%llu,%llu,%s,%d,%u,%llu,%u,%u,%u,%u,%llu,%llu,%llu,%llu,%llu,%llu,%u,%llu,%llu,%llu,%d\n",
            (unsigned long long)e.seq, (unsigned long long)e.host_us, e.stage,
            e.channel, e.adc_id, (unsigned long long)e.usb_cc,
            e.phytimer, e.elem_cnt, e.rx_flags, e.remaining,
            (unsigned long long)e.head_tick, (unsigned long long)e.end_tick,
            (unsigned long long)e.anchor_tick, (unsigned long long)e.skip_samples,
            (unsigned long long)e.r_num, (unsigned long long)e.r_den,
            e.timing_epoch, (unsigned long long)e.tick_hz,
            (unsigned long long)e.pass, (unsigned long long)e.expected_cc, e.result);
    }
};

inline recorder &state() {
    static recorder value;
    return value;
}

inline bool enabled() noexcept {
    try { return !state().path.empty(); }
    catch (...) { return false; }
}

inline void emit(event e) noexcept {
    try {
        recorder &s = state();
        if (s.path.empty()) return;
        std::lock_guard<std::mutex> guard(s.lock);
        e.seq = ++s.seen;
        e.host_us = (uint64_t)std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        if (s.first.size() < recorder::first_capacity)
            s.first.push_back(e);
        else
            s.tail[s.tail_written++ % s.tail.size()] = e;
    } catch (...) {
        // Optional diagnostics must not replace a stream result with an exception.
    }
}

inline void marker(const char *stage, int result = 0) noexcept {
    if (!enabled()) return;
    event e;
    e.stage = stage;
    e.result = result;
    emit(e);
}

inline void dump(const char *reason) noexcept {
    try {
        recorder &s = state();
        if (s.path.empty()) return;
        std::lock_guard<std::mutex> guard(s.lock);
        FILE *f = std::fopen(s.path.c_str(), "w");
        if (!f) {
            std::fprintf(stderr, "RFNM RX trace: cannot write %s (errno %d)\n",
                         s.path.c_str(), errno);
            return;
        }
        const size_t n = (size_t)std::min<uint64_t>(s.tail_written, s.tail.size());
        const uint64_t retained = s.first.size() + n;
        std::fprintf(f, "# rfnm_rx_trace_v1\n# reason=%s total_events=%llu retained=%llu omitted=%llu tail_capacity=%zu\n",
                     reason, (unsigned long long)s.seen, (unsigned long long)retained,
                     (unsigned long long)(s.seen - retained), s.tail.size());
        std::fputs("seq,host_us,stage,channel,adc_id,usb_cc,phytimer,elem_cnt,rx_flags,remaining,head_tick,end_tick,anchor_tick,skip_samples,r_num,r_den,timing_epoch,tick_hz,pass,expected_cc,result\n", f);
        for (const auto &e : s.first) recorder::write_row(f, e);
        for (size_t i = 0; i < n; ++i)
            recorder::write_row(f, s.tail[(s.tail_written - n + i) % s.tail.size()]);
        const bool failed = std::ferror(f);
        const int closed = std::fclose(f);
        if (failed || closed)
            std::fprintf(stderr, "RFNM RX trace: write failed for %s\n", s.path.c_str());
        else
            std::fprintf(stderr, "RFNM RX metadata trace saved: %s (%llu events; %llu omitted)\n",
                         s.path.c_str(), (unsigned long long)retained,
                         (unsigned long long)(s.seen - retained));
    } catch (...) {
        std::fputs("RFNM RX trace: dump failed\n", stderr);
    }
}

}} // namespace rfnm::rx_metadata_trace
