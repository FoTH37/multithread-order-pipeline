#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include <pthread.h>
#include <sched.h>

#include "msg.h"
#include "ring.h"
#include "strategy.h"

namespace {

using Clock = std::chrono::steady_clock;

// 每条环的槽位数，编译期可覆盖：make RING_CAP=128
// 256 是延迟和吞吐的平衡点；128 延迟更低但吞吐少 30%。
// 环的容量就是它的工作集大小，开大反而慢 —— 见 README「环容量」
#ifndef RING_CAP
#define RING_CAP (1u << 8)
#endif

// 筛选放在哪：1 = reader 里（只把命中的推进环），0 = worker 里（全部推进环）
// 默认 0：实测延迟低 20~1000 倍，而且有状态的决策只能在 worker 里做
#ifndef FILTER_IN_READER
#define FILTER_IN_READER 0
#endif
constexpr std::size_t RING_SLOTS = static_cast<std::size_t>(RING_CAP);

inline void cpu_relax() {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#endif
}

// 防止编译器把整条计算链当成死代码删掉
inline void keep(std::uint64_t v) {
    asm volatile("" : : "r"(v) : "memory");
}

// 读时间戳计数器：约几纳秒，用于采样测量延迟
inline std::uint32_t rdtsc32() {
    return static_cast<std::uint32_t>(__builtin_ia32_rdtsc()) & 0x7FFFFFFFu;
}

// TSC 每微秒多少拍，启动时校准一次
double g_tsc_per_us = 3000.0;

double calibrate_tsc_per_us() {
    const auto t0 = Clock::now();
    const std::uint64_t c0 = __builtin_ia32_rdtsc();
    while (std::chrono::duration<double, std::milli>(Clock::now() - t0).count() < 20.0) {
        cpu_relax();
    }
    const std::uint64_t c1 = __builtin_ia32_rdtsc();
    const double us = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
    return us > 0.0 ? static_cast<double>(c1 - c0) / us : 3000.0;
}

// 采样间隔：每 64 条打一个时间戳
constexpr std::size_t SAMPLE_EVERY = 64;
// 延迟直方图：0..63 微秒各一桶，最后一桶是溢出
constexpr std::size_t LAT_BUCKETS = 65;

int cpu_count() {
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(0, sizeof(set), &set) != 0) return 1;
    return CPU_COUNT(&set);
}

void pin_to(int cpu) {
    int n = cpu_count();
    if (cpu < 0) cpu = 0;
    if (cpu >= n) cpu = n - 1;
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
}

struct Result {
    double total_ms  = 0.0;
    double reader_ms = 0.0;
    std::uint64_t matched      = 0;
    std::uint64_t full_retries = 0;   // 环满导致 push 失败的次数，>0 说明 read 侧追上了 write 侧
    std::vector<std::uint64_t> per_worker;   // 每个 worker 的业务负载（按活跃度加权）
    std::vector<std::uint64_t> per_worker_pops;   // 每个 worker 取出的消息条数
    std::vector<std::uint64_t> per_worker_idle;   // 每个 worker 空转自旋的次数
    double merge_mean_ms = 0.0;   // 合并引入的等待：平均每批多久
    double merge_max_ms  = 0.0;   // 合并引入的等待：最长一批多久
    std::vector<std::uint32_t> lat_ns;   // 采样到的端到端延迟（纳秒）
};

double ms_since(Clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

// 每个标的的状态：worker 私有，别的线程看不见，所以不需要任何同步。
// 这就是「按 key 分片消灭锁」的落点 —— 状态没少，只是不再共享。
struct SymbolState {
    float         last_price = 0.0f;
    std::uint32_t total      = 0;
    std::uint32_t buys       = 0;
};

Result run_single(const std::vector<Msg>& data, int work_cost, bool do_pin) {
    if (do_pin) pin_to(0);

    std::uint64_t acc = 0, matched = 0;
    const auto t0 = Clock::now();
    for (const Msg& m : data) {
        if (accept(m)) {
            acc += consume(m, work_cost);
            ++matched;
        }
    }
    const double ms = ms_since(t0);
    keep(acc);

    Result r;
    r.total_ms  = ms;
    r.reader_ms = ms;
    r.matched   = matched;
    return r;
}

// nreaders 个 reader（每个对应一条独立的输入流），每个 reader 自己一套环，
// worker i 轮询所有 reader 的 ring[i]。每条环仍然是 SPSC。
template <typename MakeRing>
Result run_pipeline(const std::vector<Msg>& data, std::size_t nreaders, std::size_t nworkers,
                    const Alloc& alloc, int work_cost, std::size_t merge, bool stateful,
                    bool do_pin, MakeRing make) {
    using Ptr = decltype(make());

    std::vector<std::vector<Ptr>> rings(nreaders);
    for (auto& row : rings) {
        row.resize(nworkers);
        for (auto& p : row) p = make();
    }

    std::atomic<int>           readers_left{static_cast<int>(nreaders)};
    std::atomic<double>        reader_ms{0.0};
    std::atomic<std::uint64_t> acc_total{0};
    std::atomic<std::uint64_t> matched_total{0};
    std::atomic<std::uint64_t> full_total{0};
    std::atomic<double>        merge_max{0.0};
    std::vector<double>        merge_sums(nreaders, 0.0);
    std::vector<std::uint64_t> merge_batch_counts(nreaders, 0);
    std::vector<std::uint64_t> per_worker_load(nworkers, 0);
    std::vector<std::uint64_t> per_worker_pops(nworkers, 0);
    std::vector<std::uint64_t> per_worker_idle(nworkers, 0);
    std::vector<std::vector<std::uint32_t>> lat_all(nworkers);

    const auto t0 = Clock::now();

    std::vector<std::thread> readers;
    readers.reserve(nreaders);
    for (std::size_t r = 0; r < nreaders; ++r) {
        readers.emplace_back([&, r] {
            if (do_pin) pin_to(static_cast<int>(r));

            // 每条输入流分一段连续的数据，模拟两个交易所各自的行情
            const std::size_t i0 = data.size() * r / nreaders;
            const std::size_t i1 = data.size() * (r + 1) / nreaders;

            std::vector<std::uint32_t> seq(alloc.table.size(), 0);   // 每个 reader 自己的轮转计数

            // 合并用的暂存区：同一批里每个标的只留最后一条
            const std::size_t nstock = alloc.table.size();
            std::vector<Msg>           pending;
            std::vector<std::uint8_t>  dirty;
            std::vector<std::uint16_t> touched;
            double        msum = 0.0, mmax = 0.0;
            std::uint64_t mbatch = 0;
            if (merge > 0) {
                pending.resize(nstock);
                dirty.assign(nstock, 0);
                touched.reserve(merge < nstock ? merge : nstock);
            }

            std::uint64_t retries = 0;
            auto emit = [&](const Msg& m) {
                const std::uint16_t e = alloc.table[m.id];
                std::size_t s;
                if ((e & 0x8000u) == 0) {
                    s = e;                                        // 普通标的：一次索引
                } else {
                    // 拆开的标的：按序号轮流分到它的几条环
                    const unsigned shift = (e >> 12) & 7u;
                    const std::size_t off = e & 0x0FFFu;
                    s = alloc.hot_bins[off + (seq[m.id]++ & ((1u << shift) - 1u))];
                }
                while (!rings[r][s]->push(m)) { cpu_relax(); ++retries; }
            };

            std::size_t cnt = 0;
            std::size_t sampled = 0;
            auto t_batch = Clock::now();
            for (std::size_t i = i0; i < i1; ++i) {
#if FILTER_IN_READER
                if (!stateful && !accept(data[i])) continue;   // 有状态时必须全部交给 worker
#endif
                Msg m = data[i];
                if ((sampled++ & (SAMPLE_EVERY - 1)) == 0) m.stamp = 0x80000000u | rdtsc32();
                if (merge == 0) { emit(m); continue; }

                if (dirty[m.id] == 0) { dirty[m.id] = 1; touched.push_back(m.id); }
                pending[m.id] = m;
                if (++cnt >= merge) {
                    const double d = ms_since(t_batch);
                    msum += d;
                    if (d > mmax) mmax = d;
                    ++mbatch;
                    for (auto id : touched) emit(pending[id]);
                    for (auto id : touched) dirty[id] = 0;
                    touched.clear();
                    cnt = 0;
                    t_batch = Clock::now();
                }
            }
            if (merge > 0) {                       // 收尾把不足一批的也发出去
                const double d = ms_since(t_batch);
                msum += d;
                if (d > mmax) mmax = d;
                ++mbatch;
                for (auto id : touched) emit(pending[id]);
            }
            for (auto& p : rings[r]) p->flush_head();   // 把最后不足一批的也发布出去

            // 记录最慢的那个 reader
            const double ms = ms_since(t0);
            double seen = reader_ms.load(std::memory_order_relaxed);
            while (ms > seen && !reader_ms.compare_exchange_weak(seen, ms)) {}

            readers_left.fetch_sub(1, std::memory_order_release);
            full_total.fetch_add(retries, std::memory_order_relaxed);
            merge_sums[r] = msum;
            merge_batch_counts[r] = mbatch;
            double seen_max = merge_max.load(std::memory_order_relaxed);
            while (mmax > seen_max && !merge_max.compare_exchange_weak(seen_max, mmax)) {}
        });
    }

    std::vector<std::thread> workers;
    workers.reserve(nworkers);
    for (std::size_t w = 0; w < nworkers; ++w) {
        workers.emplace_back([&, w] {
            if (do_pin) pin_to(static_cast<int>(nreaders) + static_cast<int>(w));

            std::uint64_t acc = 0, matched = 0, load_units = 0, pops = 0, idle = 0;
            std::vector<SymbolState> state;          // 本 worker 私有的按标的状态
            if (stateful) state.resize(alloc.table.size());
            std::vector<std::uint32_t> lat;
            lat.reserve(65536);
            auto handle = [&](const Msg& x) {
                if ((x.stamp & 0x80000000u) != 0) {
                    // 从 reader 拿起这条消息，到 worker 开始处理，中间隔了多久
                    const std::uint32_t d = (rdtsc32() - (x.stamp & 0x7FFFFFFFu)) & 0x7FFFFFFFu;
                    lat.push_back(static_cast<std::uint32_t>(
                        static_cast<double>(d) * 1000.0 / g_tsc_per_us));
                }
                if (stateful) {
                    // 有状态的处理：先读上一笔留下的状态，再更新它
                    SymbolState& s = state[x.id];
                    const bool rising = (x.second > s.last_price);
                    s.last_price = x.second;
                    ++s.total;
                    if (x.buy) ++s.buys;

                    if (rising && accept(x)) {          // 决策依赖状态
                        acc += consume(x, work_cost);
                        ++matched;
                        load_units += x.weight;
                    }
                    return;
                }
                // 筛选在 reader 里做过了，进来的都直接处理；否则在这里筛
#if FILTER_IN_READER
                acc += consume(x, work_cost);
                ++matched;
                load_units += x.weight;   // 用活跃度加权，才是真实负载
#else
                if (accept(x)) {
                    acc += consume(x, work_cost);
                    ++matched;
                    load_units += x.weight;
                }
#endif
            };

            Msg m;
            for (;;) {
                bool progress = false;
                for (std::size_t r = 0; r < nreaders; ++r) {
                    while (rings[r][w]->pop(m)) {
                        handle(m);
                        ++pops;
                        progress = true;
                    }
                }
                if (progress) continue;

                if (readers_left.load(std::memory_order_acquire) != 0) {
                    cpu_relax();
                    ++idle;
                    continue;
                }
                // 所有 reader 都收工了，再扫一遍确认真的空了
                progress = false;
                for (std::size_t r = 0; r < nreaders; ++r) {
                    while (rings[r][w]->pop(m)) {
                        handle(m);
                        ++pops;
                        progress = true;
                    }
                }
                if (!progress) break;
            }
            for (std::size_t r = 0; r < nreaders; ++r) rings[r][w]->flush_tail();

            per_worker_load[w] = load_units;
            per_worker_pops[w] = pops;
            per_worker_idle[w] = idle;
            lat_all[w] = std::move(lat);
            acc_total.fetch_add(acc, std::memory_order_relaxed);
            matched_total.fetch_add(matched, std::memory_order_relaxed);
        });
    }

    for (auto& t : readers) t.join();
    for (auto& t : workers) t.join();
    const double total = ms_since(t0);
    keep(acc_total.load());

    Result r;
    r.total_ms     = total;
    r.reader_ms    = reader_ms.load();
    r.matched      = matched_total.load();
    r.full_retries = full_total.load();
    r.per_worker   = per_worker_load;
    r.per_worker_pops = per_worker_pops;
    r.per_worker_idle = per_worker_idle;

    std::size_t nlat = 0;
    for (const auto& v : lat_all) nlat += v.size();
    r.lat_ns.reserve(nlat);
    for (auto& v : lat_all) r.lat_ns.insert(r.lat_ns.end(), v.begin(), v.end());
    std::sort(r.lat_ns.begin(), r.lat_ns.end());
    const std::uint64_t nb = [&] {
        std::uint64_t s = 0;
        for (auto v : merge_batch_counts) s += v;
        return s;
    }();
    double msum_all = 0.0;
    for (auto v : merge_sums) msum_all += v;
    r.merge_mean_ms = nb ? msum_all / static_cast<double>(nb) : 0.0;
    r.merge_max_ms  = merge_max.load();
    return r;
}

void usage(const char* argv0) {
    std::printf(
        "用法: %s [选项]\n"
        "  --count N       消息总条数，默认 2000000\n"
        "  --stocks N      不同标的个数，默认 32（真实市场是几千）\n"
        "  --skew X        活跃度幂律指数，默认 0.8；0 = 所有标的等量\n"
        "  --readers N     输入流条数（模拟几个交易所），默认 1\n"
        "  --workers N     worker 线程数，默认 6\n"
        "  --work-cost N   业务函数注入的计算量，给定时只跑这一档\n"
        "                  不给时扫 {0, 200, 1000} 三档\n"
        "  --alloc MODE    分片分配：split（默认，LPT + 拆最热的）| lpt | hash\n"
        "  --batch N       索引每 N 条发布一次，默认 64\n"
        "  --merge N       合并：每 N 条消息里，同一标的只投递最后一条；0 = 不合并\n"
        "  --rounds N      每档重复几次取最快，默认 3\n"
        "  --packed        head/tail 挤在同一条 cache line，复现伪共享\n"
        "  --naive         同时跑朴素环做对照\n"
        "  --stateful      有状态处理：每个 worker 维护自己的按标的状态，决策依赖历史\n"
        "  --pin           绑定 CPU（虚拟机里通常更慢，默认关闭）\n",
        argv0);
}

void print_row(int work_cost, const char* variant, const Result& r, std::size_t count, double speedup) {
    const double ns_per_msg = r.total_ms * 1e6 / static_cast<double>(count);
    const double mmsg_s     = static_cast<double>(count) / (r.total_ms * 1000.0);
    if (speedup > 0.0) {
        std::printf("%-9d %-10s %11.2f %9.2f %10.1f %10.1f %9llu %7.2fx\n",
                    work_cost, variant, r.total_ms, ns_per_msg, mmsg_s, r.reader_ms,
                    static_cast<unsigned long long>(r.full_retries), speedup);
    } else {
        std::printf("%-9d %-10s %11.2f %9.2f %10.1f %10.1f %9llu %7s\n",
                    work_cost, variant, r.total_ms, ns_per_msg, mmsg_s, r.reader_ms,
                    static_cast<unsigned long long>(r.full_retries), "-");
    }
}

void report_load(const std::vector<std::uint64_t>& load, std::size_t nworkers,
                 const std::vector<std::uint16_t>& tbl_hash,
                 const std::vector<std::uint16_t>& tbl_lpt) {
    std::uint64_t total = 0;
    for (auto v : load) total += v;
    if (total == 0) return;

    std::vector<std::size_t> order(load.size());
    for (std::size_t i = 0; i < load.size(); ++i) order[i] = i;
    std::sort(order.begin(), order.end(),
              [&](std::size_t a, std::size_t b) { return load[a] > load[b]; });

    auto share = [&](std::size_t k) {
        std::uint64_t s = 0;
        for (std::size_t i = 0; i < k && i < load.size(); ++i) s += load[order[i]];
        return 100.0 * static_cast<double>(s) / static_cast<double>(total);
    };

    const double avg_load = static_cast<double>(total) / static_cast<double>(nworkers);
    const double floor_ratio = avg_load > 0.0
                             ? static_cast<double>(load[order[0]]) / avg_load : 0.0;

    std::printf("标的负载分布：top1=%.1f%%  top5=%.1f%%  top10=%.1f%%\n",
                share(1), share(5), share(10));
    std::printf("分配方案：    hash=%.2fx    LPT=%.2fx    单品下界=%.2fx\n\n",
                imbalance_of(tbl_hash, load, nworkers),
                imbalance_of(tbl_lpt, load, nworkers),
                floor_ratio);
}

}  // namespace

int main(int argc, char** argv) {
    std::size_t count      = 2'000'000;
    std::size_t stocks     = 32;
    double      skew       = 0.8;   // 活跃度幂律指数，0 = 均匀
    std::size_t nreaders   = 1;
    std::size_t nworkers   = 6;
    int         work_cost_once = -1;
    int         rounds     = 3;
    int         batch      = 64;
    std::size_t merge      = 0;
    bool        packed     = false;
    bool        do_pin     = false;
    bool        stateful   = false;
    bool        also_naive = false;
    int         alloc_mode = 2;   // 0 = hash, 1 = lpt, 2 = lpt + 拆最热的标的

    // 拼错参数时 strtoull/atoi 会静默返回 0，这里改成直接报错
    auto to_size = [](const char* s, const char* name) -> std::size_t {
        if (*s == '-') {
            std::fprintf(stderr, "参数 %s 不能为负数，收到: %s\n", name, s);
            std::exit(1);
        }
        char* end = nullptr;
        const unsigned long long v = std::strtoull(s, &end, 10);
        if (end == s || *end != '\0') {
            std::fprintf(stderr, "参数 %s 需要非负整数，收到: %s\n", name, s);
            std::exit(1);
        }
        return static_cast<std::size_t>(v);
    };
    auto to_int = [](const char* s, const char* name) -> int {
        char* end = nullptr;
        const long v = std::strtol(s, &end, 10);
        if (end == s || *end != '\0') {
            std::fprintf(stderr, "参数 %s 需要整数，收到: %s\n", name, s);
            std::exit(1);
        }
        return static_cast<int>(v);
    };

    for (int i = 1; i < argc; ++i) {
        if (!std::strcmp(argv[i], "--count") && i + 1 < argc) {
            count = to_size(argv[++i], "--count");
        } else if (!std::strcmp(argv[i], "--stocks") && i + 1 < argc) {
            stocks = to_size(argv[++i], "--stocks");
        } else if (!std::strcmp(argv[i], "--skew") && i + 1 < argc) {
            skew = std::atof(argv[++i]);
        } else if (!std::strcmp(argv[i], "--readers") && i + 1 < argc) {
            nreaders = to_size(argv[++i], "--readers");
        } else if (!std::strcmp(argv[i], "--workers") && i + 1 < argc) {
            nworkers = to_size(argv[++i], "--workers");
        } else if (!std::strcmp(argv[i], "--work-cost") && i + 1 < argc) {
            work_cost_once = to_int(argv[++i], "--work-cost");
        } else if (!std::strcmp(argv[i], "--batch") && i + 1 < argc) {
            batch = to_int(argv[++i], "--batch");
        } else if (!std::strcmp(argv[i], "--merge") && i + 1 < argc) {
            merge = to_size(argv[++i], "--merge");
        } else if (!std::strcmp(argv[i], "--rounds") && i + 1 < argc) {
            rounds = to_int(argv[++i], "--rounds");
        } else if (!std::strcmp(argv[i], "--alloc") && i + 1 < argc) {
            const char* m = argv[++i];
            if (!std::strcmp(m, "split"))     alloc_mode = 2;
            else if (!std::strcmp(m, "lpt"))  alloc_mode = 1;
            else if (!std::strcmp(m, "hash")) alloc_mode = 0;
            else { usage(argv[0]); return 1; }
        } else if (!std::strcmp(argv[i], "--packed")) {
            packed = true;
        } else if (!std::strcmp(argv[i], "--naive")) {
            also_naive = true;
        } else if (!std::strcmp(argv[i], "--stateful")) {
            stateful = true;
        } else if (!std::strcmp(argv[i], "--pin")) {
            do_pin = true;
        } else {
            usage(argv[0]);
            return 1;
        }
    }
    if (nreaders == 0) nreaders = 1;
    if (nworkers == 0) nworkers = 1;
    g_tsc_per_us = calibrate_tsc_per_us();
    if (rounds < 1) rounds = 1;
    if (count == 0) count = 1;
    if (batch < 1) batch = 1;
    // batch 超过环深的 1/4，生产者要攒满一整环才发布索引，读者等不到数据 → 死锁
    const int max_batch = RING_SLOTS / 4 > 0 ? static_cast<int>(RING_SLOTS / 4) : 1;
    if (batch > max_batch) {
        std::fprintf(stderr, "参数 --batch 超过环深(%zu)的 1/4，已改为 %d\n",
                     RING_SLOTS, max_batch);
        batch = max_batch;
    }

    std::vector<int> works;
    if (work_cost_once >= 0) works.push_back(work_cost_once);
    else works = {0, 200, 1000};

    std::vector<Msg> data = make_data(count, stocks, skew);
    std::size_t pass = 0;
    std::uint64_t weight_sum = 0;
    for (const Msg& m : data) {
        if (accept(m)) ++pass;
        weight_sum += m.weight;
    }

    std::printf("cpu=%d  stocks=%zu  skew=%.2f  平均活跃度=%.1f  readers=%zu  workers=%zu  环=%zu KB/条 × %zu 条  batch=%d  %s\n",
                cpu_count(), stocks, skew,
                static_cast<double>(weight_sum) / static_cast<double>(count),
                nreaders, nworkers, (RING_SLOTS * sizeof(Msg)) / 1024,
                nreaders * nworkers, batch, stateful ? "有状态" : "无状态");
    std::printf("messages=%zu  pass=%zu (%.2f%%)  rounds=%d  pin=%s\n\n",
                count, pass, 100.0 * static_cast<double>(pass) / static_cast<double>(count),
                rounds, do_pin ? "on" : "off");

    std::printf("%-9s %-10s %11s %9s %10s %10s %9s %7s\n",
                "work_cost", "variant", "total_ms", "ns/msg", "M msg/s", "reader_ms", "环满", "vs单线程");

    const std::vector<std::uint64_t> load = measure_load(data, stocks);
    const std::vector<std::uint16_t> tbl_hash = build_hash_table(stocks, nworkers);
    const std::vector<std::uint16_t> tbl_lpt  = build_lpt_table(load, nworkers);

    report_load(load, nworkers, tbl_hash, tbl_lpt);
    const Alloc alloc = build_alloc(load, nworkers, alloc_mode != 0, alloc_mode == 2);
    const char* mode_name = alloc_mode == 0 ? "hash(name)"
                          : alloc_mode == 1 ? "LPT（不拆）"
                          : "LPT + 拆最热的标的";
    std::printf("分片分配：    %s   被拆的标的数=%zu\n\n", mode_name, alloc.hot_bins.size());

    for (int w : works) {
        Result rs;
        rs.total_ms = 1e18;
        for (int k = 0; k < rounds; ++k) {
            Result r = run_single(data, w, do_pin);
            if (r.total_ms < rs.total_ms) rs = r;
        }
        print_row(w, "single", rs, count, 0.0);

        Result rm;
        rm.total_ms = 1e18;
        for (int k = 0; k < rounds; ++k) {
            Result r = packed
                     ? run_pipeline(data, nreaders, nworkers, alloc, w, merge, stateful, do_pin, [batch] {
                           return std::make_unique<BatchRing<RING_SLOTS, alignof(std::size_t)>>(batch);
                       })
                     : run_pipeline(data, nreaders, nworkers, alloc, w, merge, stateful, do_pin, [batch] {
                           return std::make_unique<BatchRing<RING_SLOTS, 128>>(batch);
                       });
            if (r.total_ms < rm.total_ms) rm = r;
        }
        print_row(w, "mt", rm, count, rs.total_ms / rm.total_ms);

        if (!rm.lat_ns.empty()) {
            const auto& L = rm.lat_ns;
            auto at = [&](double p) { return L[static_cast<std::size_t>(p * (L.size() - 1))]; };
            std::printf("       └ 端到端延迟（入队→开始处理，采样 1/%zu）：p50=%.0f  p90=%.0f  p99=%.0f  p99.9=%.0f  最大=%.0f ns\n",
                        SAMPLE_EVERY, static_cast<double>(at(0.50)), static_cast<double>(at(0.90)),
                        static_cast<double>(at(0.99)), static_cast<double>(at(0.999)),
                        static_cast<double>(L.back()));
        }

        if (rm.merge_max_ms > 0.0) {
            std::printf("       └ 合并等待：平均 %.1f µs，最长 %.1f µs\n",
                        rm.merge_mean_ms * 1000.0, rm.merge_max_ms * 1000.0);
        }

        if (!rm.per_worker.empty()) {
            std::uint64_t lo = ~0ull, hi = 0, sum = 0;
            for (auto v : rm.per_worker) {
                if (v < lo) lo = v;
                if (v > hi) hi = v;
                sum += v;
            }
            const double avg = static_cast<double>(sum) / static_cast<double>(rm.per_worker.size());
            std::printf("       └ worker 业务负载(按活跃度加权) min=%llu avg=%.0f max=%llu  不均衡度 %.2fx\n",
                        static_cast<unsigned long long>(lo), avg,
                        static_cast<unsigned long long>(hi), avg > 0.0 ? hi / avg : 0.0);

            if (rm.per_worker_pops.size() == rm.per_worker.size()) {
                std::printf("         %-6s %12s %14s %14s\n", "worker", "取消息数", "业务负载", "空转次数");
                std::uint64_t idle_sum = 0;
                for (std::size_t i = 0; i < rm.per_worker.size(); ++i) {
                    std::printf("         w%-5zu %12llu %14llu %14llu\n", i,
                                static_cast<unsigned long long>(rm.per_worker_pops[i]),
                                static_cast<unsigned long long>(rm.per_worker[i]),
                                static_cast<unsigned long long>(rm.per_worker_idle[i]));
                    idle_sum += rm.per_worker_idle[i];
                }
                std::printf("         %-6s %12s %14s %14llu\n", "", "", "合计空转", 
                            static_cast<unsigned long long>(idle_sum));
            }
        }

        if (also_naive) {
            Result rn;
            rn.total_ms = 1e18;
            for (int k = 0; k < rounds; ++k) {
                Result r = packed
                         ? run_pipeline(data, nreaders, nworkers, alloc, w, merge, stateful, do_pin, [] {
                               return std::make_unique<Ring<RING_SLOTS, alignof(std::size_t)>>();
                           })
                         : run_pipeline(data, nreaders, nworkers, alloc, w, merge, stateful, do_pin, [] {
                               return std::make_unique<Ring<RING_SLOTS, 128>>();
                           });
                if (r.total_ms < rn.total_ms) rn = r;
            }
            print_row(w, "mt-naive", rn, count, rs.total_ms / rn.total_ms);
        }
        std::printf("\n");
    }

    return 0;
}
