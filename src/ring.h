#pragma once

#include <atomic>
#include <cstddef>

#include "msg.h"

// 单生产者单消费者循环队列（朴素版）。
//
// head / tail 用 alignas(Align) 分开，生产者和消费者才不会写同一条 cache line。
// Align = 128：head 和 tail 各占一条（甚至一对）cache line，安全。
// Align = 8  ：两者挤在同一行，用来复现伪共享 —— 对照实验用。
template <std::size_t Cap, std::size_t Align = 128>
class Ring {
public:
    static_assert(Cap > 0 && (Cap & (Cap - 1)) == 0, "Cap 必须是 2 的幂");

    bool push(const Msg& m) {
        std::size_t h = head_.load(std::memory_order_relaxed);   // 只有生产者写
        std::size_t t = tail_.load(std::memory_order_acquire);   // 消费者写
        if (h - t == Cap) return false;                          // 满
        slots_[h & (Cap - 1)] = m;
        head_.store(h + 1, std::memory_order_release);
        return true;
    }

    bool pop(Msg& m) {
        std::size_t t = tail_.load(std::memory_order_relaxed);   // 只有消费者写
        std::size_t h = head_.load(std::memory_order_acquire);   // 生产者写
        if (t == h) return false;                                // 空
        m = slots_[t & (Cap - 1)];
        tail_.store(t + 1, std::memory_order_release);
        return true;
    }

    // 朴素版每条都已经发布过了，收尾无事可做
    void flush_head() {}
    void flush_tail() {}

private:
    alignas(Align) std::atomic<std::size_t> head_{0};
    alignas(Align) std::atomic<std::size_t> tail_{0};
    alignas(Align) Msg slots_[Cap];
};

// 攒着发布索引的版本。
//
// 上面那个 Ring 每 push / pop 一条都要碰一次对方那条 cache line。跨核一次
// 几十到上百纳秒，比业务本身贵一个数量级。
// 这里生产者和消费者各自维护本地下标，每 batch 条才发布一次，把
// "每条消息一次跨核同步" 摊成 "每 batch 条一次"。
//
// 语义变化：消费者最多晚 batch 条才看见数据。这就是攒批的延迟代价。
template <std::size_t Cap, std::size_t Align = 128>
class BatchRing {
public:
    static_assert(Cap > 0 && (Cap & (Cap - 1)) == 0, "Cap 必须是 2 的幂");

    explicit BatchRing(std::size_t batch) : batch_(batch ? batch : 1) {}

    // ---- 生产者侧：只能由一个线程调用 ----
    bool push(const Msg& m) {
        if (p_.head - p_.tail_cache >= Cap) {                       // 只有可能满时才看对方
            p_.tail_cache = tail_pub_.load(std::memory_order_acquire);
            if (p_.head - p_.tail_cache >= Cap) return false;
        }
        slots_[p_.head & (Cap - 1)] = m;
        ++p_.head;
        if (p_.head - p_.published >= batch_) flush_head();
        return true;
    }

    // 收尾时调用，把最后不足 batch 的几条也发布出去
    void flush_head() {
        head_pub_.store(p_.head, std::memory_order_release);
        p_.published = p_.head;
    }

    // ---- 消费者侧：只能由一个线程调用 ----
    bool pop(Msg& m) {
        if (c_.tail == c_.head_cache) {
            c_.head_cache = head_pub_.load(std::memory_order_acquire);
            if (c_.tail == c_.head_cache) return false;
        }
        m = slots_[c_.tail & (Cap - 1)];
        ++c_.tail;
        if (c_.tail - c_.published >= batch_) flush_tail();
        return true;
    }

    void flush_tail() {
        tail_pub_.store(c_.tail, std::memory_order_release);
        c_.published = c_.tail;
    }

private:
    // 生产者和消费者的本地状态各占一行，避免它们自己互相踩
    struct alignas(Align) P { std::size_t head = 0, tail_cache = 0, published = 0; };
    struct alignas(Align) C { std::size_t tail = 0, head_cache = 0, published = 0; };

    alignas(Align) std::atomic<std::size_t> head_pub_{0};
    alignas(Align) std::atomic<std::size_t> tail_pub_{0};
    alignas(Align) P p_;
    alignas(Align) C c_;
    std::size_t batch_;
    alignas(Align) Msg slots_[Cap];
};
