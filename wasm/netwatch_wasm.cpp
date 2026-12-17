/**
 * netwatch_wasm.cpp
 * -----------------
 * WebAssembly build of the NetWatch detection core for the hosted demo.
 *
 * The browser can't run the inotify daemon or the gRPC server, so the hosted
 * demo compiles the SAME RollingZScoreDetector (src/detector.hpp) and the same
 * per-metric thresholds and severity rules as src/engine.cpp to WebAssembly.
 * JavaScript generates telemetry each tick and calls nw_process(); the C++
 * core decides which metrics are anomalous and how severe they are.
 */
#include "../src/detector.hpp"
#include "../src/telemetry.hpp"
#include <cmath>
#include <map>

using namespace netwatch;

namespace {

// Mirrors z_to_severity() in src/engine.cpp.
Severity z_to_severity(double z, int metric) {
    Severity base;
    double az = std::abs(z);
    if      (az > 5.0) base = Severity::CRITICAL;
    else if (az > 4.0) base = Severity::MAJOR;
    else if (az > 3.0) base = Severity::MINOR;
    else               base = Severity::WARNING;
    // packet_loss_pct (1) and error_rate (4) are escalated one level
    if (metric == 1 || metric == 4) {
        if (base == Severity::MINOR)      base = Severity::MAJOR;
        else if (base == Severity::MAJOR) base = Severity::CRITICAL;
    }
    return base;
}

// Mirrors NodeDetectors in src/engine.cpp.
struct NodeDetectors {
    RollingZScoreDetector det[5] = {
        RollingZScoreDetector(128, 3.0, 30),  // latency_ms
        RollingZScoreDetector(128, 3.0, 30),  // packet_loss_pct
        RollingZScoreDetector(128, 3.0, 30),  // jitter_ms
        RollingZScoreDetector(128, 3.5, 30),  // link_util_pct
        RollingZScoreDetector(128, 2.5, 30),  // error_rate (BER)
    };
};

std::map<int, NodeDetectors> nodes;

struct Out { int metric; double value; double z; int severity; double threshold; };
Out  out[5];
int  out_n = 0;

}  // namespace

extern "C" {

// WebAssembly here has no C++ exception runtime. The only throw in the core is
// the window_size < 2 guard in detector.hpp, which this build never hits
// (every window is 128), so a throw simply traps.
void* __cxa_allocate_exception(unsigned long) { __builtin_trap(); }
void  __cxa_throw(void*, void*, void (*)(void*)) { __builtin_trap(); }

__attribute__((export_name("nw_reset")))
void nw_reset() { nodes.clear(); out_n = 0; }

/** Feed one telemetry frame for a node. Returns the number of alerts raised. */
__attribute__((export_name("nw_process")))
int nw_process(int node, double latency, double loss, double jitter, double util, double ber) {
    auto& nd = nodes[node];
    const double v[5] = {latency, loss, jitter, util, ber};
    out_n = 0;
    for (int i = 0; i < 5; ++i) {
        RollingZScoreDetector& d = nd.det[i];
        bool anom = d.is_anomaly(v[i]);   // same order as engine.cpp: check, score, then push
        double z  = d.z_score(v[i]);
        d.push(v[i]);
        if (anom) out[out_n++] = {i, v[i], z, static_cast<int>(z_to_severity(z, i)), d.threshold()};
    }
    return out_n;
}

__attribute__((export_name("nw_alert_metric")))    int    nw_alert_metric(int i)    { return out[i].metric; }
__attribute__((export_name("nw_alert_value")))     double nw_alert_value(int i)     { return out[i].value; }
__attribute__((export_name("nw_alert_z")))         double nw_alert_z(int i)         { return out[i].z; }
__attribute__((export_name("nw_alert_severity")))  int    nw_alert_severity(int i)  { return out[i].severity; }
__attribute__((export_name("nw_alert_threshold"))) double nw_alert_threshold(int i) { return out[i].threshold; }
__attribute__((export_name("nw_samples")))
int nw_samples(int node) { auto it = nodes.find(node); return it == nodes.end() ? 0 : (int)it->second.det[0].sample_count(); }

}
