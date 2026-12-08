#pragma once

#include <cstdint>
#include <cstddef>

// 一条消息 16 字节 = 四分之一条 cache line，四条正好填满一行。
// 标的代码不再随消息传，只传 id —— 名称在冷路径用 id 查表就够了。
struct Msg {
    float   first;
    float   second;
    std::uint16_t id;       // 标的编号，热路径用它查分片表
    std::uint8_t  buy;
    std::uint8_t  weight;   // 该标的的相对活跃度，64 = 平均
    std::uint32_t stamp;    // 采样时间戳：bit31 置位表示被采样，低 31 位是 TSC
};

static_assert(sizeof(Msg) == 16, "Msg 必须是 16 字节");

// 筛选：(second - first) / first > 0.05 且 buy
// 写成乘法版本，热路径上省掉一次除法。
inline bool accept(const Msg& m) {
    return m.buy != 0 && (m.second - m.first) > 0.05f * m.first;
}

// 业务函数：模拟消费掉一条数据。
// work_cost 是基准计算量；再乘上该标的的活跃度（weight/64），
// 于是热门标的的消息不仅更多，每条也更贵 —— 和真实行情一致。
inline std::uint64_t consume(const Msg& m, int work_cost) {
    std::uint64_t x = static_cast<std::uint64_t>(m.second * 1000.0f)
                    ^ static_cast<std::uint64_t>(m.id);

    const int n = static_cast<int>((static_cast<std::int64_t>(work_cost) * m.weight) >> 6);
    for (int i = 0; i < n; ++i) {
        x = x * 6364136223846793005ull + 1442695040888963407ull;
    }
    return x;
}
