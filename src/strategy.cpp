#include "strategy.h"

#include <algorithm>
#include <cmath>

namespace {

// 对照组用的「按 id 哈希」分配，模拟没有负载信息时最简单粗暴的做法
inline std::uint64_t hash_id(std::size_t id) {
    std::uint64_t k = static_cast<std::uint64_t>(id) * 0x9E3779B97F4A7C15ull;
    return k ^ (k >> 32);
}

// worker 数是 2 的幂时走位与，否则退化成取模
inline std::size_t shard_of(std::uint64_t h, std::size_t n) {
    return (n & (n - 1)) == 0 ? static_cast<std::size_t>(h & (n - 1))
                              : static_cast<std::size_t>(h % n);
}

}  // namespace

std::vector<Msg> make_data(std::size_t n, std::size_t stocks, double skew) {
    if (stocks == 0) stocks = 1;
    if (skew < 0.0) skew = 0.0;

    std::vector<Msg> v(n);

    // 活跃度服从 Zipf：p_i ∝ 1/(i+1)^skew
    std::vector<double> p(stocks), cum(stocks);
    double sum = 0.0;
    for (std::size_t i = 0; i < stocks; ++i) {
        p[i] = std::pow(static_cast<double>(i) + 1.0, -skew);
        sum += p[i];
    }
    double sq = 0.0;
    for (std::size_t i = 0; i < stocks; ++i) {
        p[i] /= sum;
        sq += p[i] * p[i];
    }

    // weight = p_i / Σp² × 64：让消息流上的平均业务成本正好等于 work_cost。
    // 热门标的的 weight 可以到 255，冷门标的接近 1。
    std::vector<std::uint8_t> weight(stocks);
    for (std::size_t i = 0; i < stocks; ++i) {
        double w = p[i] / sq * 64.0;
        if (w < 1.0) w = 1.0;
        if (w > 255.0) w = 255.0;
        weight[i] = static_cast<std::uint8_t>(w);
    }

    double acc = 0.0;
    for (std::size_t i = 0; i < stocks; ++i) {
        acc += p[i];
        cum[i] = acc;
    }

    std::uint64_t s = 0x243F6A8885A308D3ull;
    for (std::size_t i = 0; i < n; ++i) {
        // 按活跃度抽一个标的
        s = s * 6364136223846793005ull + 1442695040888963407ull;
        const double u = static_cast<double>(s >> 11) * (1.0 / 9007199254740992.0);
        std::size_t idx = static_cast<std::size_t>(
            std::lower_bound(cum.begin(), cum.end(), u) - cum.begin());
        if (idx >= stocks) idx = stocks - 1;

        // 涨跌幅落在 [-0.06, 0.06)
        s = s * 6364136223846793005ull + 1442695040888963407ull;
        const float move = static_cast<float>((s >> 33) % 1200) / 10000.0f - 0.06f;
        s = s * 6364136223846793005ull + 1442695040888963407ull;
        const std::uint64_t pick = (s >> 40) % 100;

        Msg& m = v[i];
        m.first  = 10.0f + static_cast<float>(idx % 100) * 0.5f;
        m.second = m.first * (1.0f + move);
        m.buy    = pick < 30 ? 1 : 0;
        m.weight = weight[idx];
        m.id     = static_cast<std::uint16_t>(idx);
    }
    return v;
}

Alloc build_alloc(const std::vector<std::uint64_t>& load, std::size_t nworkers,
                  bool lpt, bool split) {
    Alloc a;
    a.table.assign(load.size(), 0);
    if (nworkers == 0) return a;

    if (!lpt) {
        for (std::size_t i = 0; i < load.size(); ++i) {
            a.table[i] = static_cast<std::uint16_t>(shard_of(hash_id(i), nworkers));
        }
        return a;
    }

    std::uint64_t total = 0;
    for (auto v : load) total += v;
    const double avg = static_cast<double>(total) / static_cast<double>(nworkers);

    // 负载超过平均值的标的要拆成若干份，份数是 2 的幂、且不超过 worker 数
    std::vector<unsigned> width(load.size(), 1);
    if (split && avg > 0.0) {
        for (std::size_t i = 0; i < load.size(); ++i) {
            unsigned k = 1;
            while (k * 2 <= nworkers && static_cast<double>(load[i]) / k > avg) k <<= 1;
            width[i] = k;
        }
    }

    struct Item { std::size_t id; std::uint64_t w; };
    std::vector<Item> items;
    items.reserve(load.size() * 2);
    for (std::size_t i = 0; i < load.size(); ++i) {
        const std::uint64_t per = load[i] / width[i];
        for (unsigned j = 0; j < width[i]; ++j) items.push_back({i, per});
    }
    std::sort(items.begin(), items.end(),
              [](const Item& x, const Item& y) { return x.w > y.w; });

    std::vector<std::uint64_t> bins(nworkers, 0);
    std::vector<std::vector<std::uint16_t>> id_bins(load.size());
    for (const Item& it : items) {
        std::size_t best = nworkers;
        for (std::size_t b = 0; b < nworkers; ++b) {
            bool used = false;
            for (auto x : id_bins[it.id]) {
                if (x == b) { used = true; break; }
            }
            if (used) continue;                       // 同一标的的各份必须分到不同环
            if (best == nworkers || bins[b] < bins[best]) best = b;
        }
        if (best == nworkers) best = 0;
        bins[best] += it.w;
        id_bins[it.id].push_back(static_cast<std::uint16_t>(best));
    }

    for (std::size_t i = 0; i < load.size(); ++i) {
        if (id_bins[i].size() <= 1) {
            a.table[i] = id_bins[i].empty() ? 0 : id_bins[i][0];
        } else {
            unsigned k = 1, shift = 0;
            while (k < id_bins[i].size()) { k <<= 1; ++shift; }
            const std::uint16_t off = static_cast<std::uint16_t>(a.hot_bins.size());
            for (auto b : id_bins[i]) a.hot_bins.push_back(b);
            a.table[i] = static_cast<std::uint16_t>(0x8000u | (shift << 12) | (off & 0x0FFFu));
        }
    }
    return a;
}

std::vector<std::uint64_t> measure_load(const std::vector<Msg>& data, std::size_t stocks) {
    std::vector<std::uint64_t> load(stocks, 0);
    for (const Msg& m : data) {
        if (accept(m)) load[m.id] += m.weight;
    }
    return load;
}

// 现在的做法：哈希名字再取模
std::vector<std::uint16_t> build_hash_table(std::size_t stocks, std::size_t nworkers) {
    std::vector<std::uint16_t> t(stocks, 0);
    for (std::size_t i = 0; i < stocks; ++i) {
        t[i] = static_cast<std::uint16_t>(shard_of(hash_id(i), nworkers));
    }
    return t;
}

// LPT：按负载降序排，每次塞进当前最轻的桶
std::vector<std::uint16_t> build_lpt_table(const std::vector<std::uint64_t>& load,
                                           std::size_t nworkers) {
    std::vector<std::size_t> order(load.size());
    for (std::size_t i = 0; i < load.size(); ++i) order[i] = i;
    std::sort(order.begin(), order.end(),
              [&](std::size_t a, std::size_t b) { return load[a] > load[b]; });

    std::vector<std::uint64_t> bins(nworkers, 0);
    std::vector<std::uint16_t> t(load.size(), 0);
    for (std::size_t k = 0; k < order.size(); ++k) {
        const std::size_t i = order[k];
        std::size_t best = 0;
        for (std::size_t b = 1; b < nworkers; ++b) {
            if (bins[b] < bins[best]) best = b;
        }
        t[i] = static_cast<std::uint16_t>(best);
        bins[best] += load[i];
    }
    return t;
}

double imbalance_of(const std::vector<std::uint16_t>& table,
                    const std::vector<std::uint64_t>& load, std::size_t nworkers) {
    std::vector<std::uint64_t> bins(nworkers, 0);
    for (std::size_t i = 0; i < load.size(); ++i) bins[table[i]] += load[i];
    std::uint64_t hi = 0, sum = 0;
    for (auto x : bins) { if (x > hi) hi = x; sum += x; }
    const double avg = static_cast<double>(sum) / static_cast<double>(nworkers);
    return avg > 0.0 ? static_cast<double>(hi) / avg : 0.0;
}
