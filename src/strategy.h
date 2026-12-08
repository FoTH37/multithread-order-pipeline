#pragma once

#include <cstdint>
#include <vector>

#include "msg.h"

// 分片方案：table 编码每个标的的去向。
//  bit15 = 1 表示这只标的被拆到了多条环，此时低 12 位是 hot_bins 的下标、
//  12..14 位是 log2(份数)。热路径上就是一次 load + 一次分支。
struct Alloc {
    std::vector<std::uint16_t> table;
    std::vector<std::uint16_t> hot_bins;
};

// 数据生成
std::vector<Msg> make_data(std::size_t n, std::size_t stocks, double skew);

// 按标的统计业务负载（按活跃度加权）
std::vector<std::uint64_t> measure_load(const std::vector<Msg>& data, std::size_t stocks);

// 三种分片表：哈希取模 / LPT / LPT + 拆最热的标的
std::vector<std::uint16_t> build_hash_table(std::size_t stocks, std::size_t nworkers);
std::vector<std::uint16_t> build_lpt_table(const std::vector<std::uint64_t>& load,
                                           std::size_t nworkers);

// 最忙的 worker 相对平均值的倍数，1.00 表示完美均衡
double imbalance_of(const std::vector<std::uint16_t>& table,
                    const std::vector<std::uint64_t>& load, std::size_t nworkers);

Alloc build_alloc(const std::vector<std::uint64_t>& load, std::size_t nworkers,
                  bool lpt, bool split);
