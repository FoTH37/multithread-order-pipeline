#!/bin/bash
# 复现 README 里的各组对照实验。
# 用法：bash experiments.sh [组号]    不给组号就跑全部
set -e
cd "$(dirname "$0")"

BASE="--readers 2 --workers 6 --stocks 2000 --skew 0.8 --alloc split"
N=20000000

qps_of()  { awk '/ mt /{print $5}'; }
lat_of()  { grep -oP 'p50=\K[0-9]+'; }
lat99_of(){ grep -oP 'p99=\K[0-9]+'; }

row() {  # row <标签> <输出>
    local out=$2
    printf '%-22s %8s M/s   p50=%-8s p99=%s\n' \
        "$1" "$(echo "$out" | qps_of)" "$(echo "$out" | lat_of)" "$(echo "$out" | lat99_of)"
}

ONLY=${1:-all}

# ---------------------------------------------------------------- 1
if [ "$ONLY" = all ] || [ "$ONLY" = 1 ]; then
echo "########## 1) 朴素环 vs 攒批发布索引（200 万条，均匀分布，work_cost=1000）"
B1="--readers 1 --workers 6 --stocks 2000 --skew 0 --alloc hash --count 2000000 --work-cost 1000"
S=$(./demo1 $B1 --rounds 3 | awk '/single/{print $3}')
printf '%-22s %8.2f ms\n' "单线程" "$S"
NA=$(./demo1 $B1 --rounds 3 --naive | awk '/mt-naive/{print $3}')
printf '%-22s %8.2f ms   加速=%.2fx\n' "朴素环（每条同步）" "$NA" "$(echo "$S $NA" | awk '{print $1/$2}')"
for b in 1 8 64 256; do
    M=$(./demo1 $B1 --batch $b --rounds 3 | awk '/ mt /{print $3}')
    printf '%-22s %8.2f ms   加速=%.2fx\n' "攒批 batch=$b" "$M" "$(echo "$S $M" | awk '{print $1/$2}')"
done
echo
fi

# ---------------------------------------------------------------- 2
if [ "$ONLY" = all ] || [ "$ONLY" = 2 ]; then
echo "########## 2) 伪共享（200 万条）"
B2="--readers 1 --workers 6 --stocks 2000 --skew 0 --alloc hash --count 2000000 --work-cost 1000"
for f in "" "--packed"; do
    s=$(./demo1 $B2 --rounds 3 $f | awk '/single/{print $3}')
    m=$(./demo1 $B2 --rounds 3 $f | awk '/ mt /{print $3}')
    printf '%-22s %8.2f ms  加速=%.2fx\n' "${f:-分开 128B}" "$m" "$(echo "$s $m" | awk '{print $1/$2}')"
done
echo
fi

# ---------------------------------------------------------------- 3
if [ "$ONLY" = all ] || [ "$ONLY" = 3 ]; then
echo "########## 3) 业务成本决定是否值得拆"
B3="--readers 1 --workers 6 --stocks 2000 --skew 0 --alloc hash --count 2000000"
for wc in 0 200 1000; do
    out=$(./demo1 $B3 --work-cost $wc --rounds 3)
    printf 'work_cost=%-6s 单线程 %6.2f ns/条   多线程 %6.2f ns/条   加速 %.2fx\n' "$wc" \
        "$(echo "$out" | awk '/single/{print $4}')" \
        "$(echo "$out" | awk '/ mt /{print $4}')" \
        "$(echo "$out" | awk '/single/{s=$3} / mt /{print s/$3}')"
done
echo
fi

# ---------------------------------------------------------------- 4
if [ "$ONLY" = all ] || [ "$ONLY" = 4 ]; then
echo "########## 4) 负载不均：hash / LPT / 拆热票"
for sk in 0 0.8 1.2; do
    for a in hash lpt split; do
        out=$(./demo1 $BASE --skew $sk --alloc $a --count $N --work-cost 1000 --rounds 2)
        printf 'skew=%-4s %-6s %8s M/s   不均衡=%-6s\n' "$sk" "$a" \
            "$(echo "$out" | qps_of)" \
            "$(echo "$out" | grep -oP '不均衡度 \K[0-9.]+')"
    done
done
echo
fi

# ---------------------------------------------------------------- 5
if [ "$ONLY" = all ] || [ "$ONLY" = 5 ]; then
echo "########## 5) 线程配比"
for cfg in "1 7" "2 5" "2 6" "2 7" "2 8"; do
    set -- $cfg
    out=$(./demo1 --readers $1 --workers $2 --stocks 2000 --skew 0.8 --alloc split \
              --count $N --work-cost 1000 --rounds 2)
    printf 'R%s+W%s (%s 线程)      %8s M/s\n' "$1" "$2" "$(( $1 + $2 ))" "$(echo "$out" | qps_of)"
done
echo
fi

# ---------------------------------------------------------------- 6
if [ "$ONLY" = all ] || [ "$ONLY" = 6 ]; then
echo "########## 6) 筛选放在哪（需要重编）"
for f in 0 1; do
    make -s TARGET="x_filter$f" FILTER=$f RING_CAP=256
    out=$(./"x_filter$f" $BASE --count $N --work-cost 1000 --rounds 2)
    row "$([ $f = 0 ] && echo '筛选在 worker' || echo '筛选在 reader')" "$out"
done
echo
fi

# ---------------------------------------------------------------- 7
if [ "$ONLY" = all ] || [ "$ONLY" = 7 ]; then
echo "########## 7) 环深：延迟-吞吐曲线（有状态）"
for d in 64 128 256 512 1024 2048 4096; do
    make -s TARGET="x_ring$d" RING_CAP=$d FILTER=0
    out=$(./"x_ring$d" $BASE --count $N --work-cost 1000 --stateful --rounds 2)
    row "环深 $d" "$out"
done
echo
fi

# ---------------------------------------------------------------- 8
if [ "$ONLY" = all ] || [ "$ONLY" = 8 ]; then
echo "########## 8) 有状态 vs 无状态（环深 256）"
make -s TARGET=x_state FILTER=0 RING_CAP=256
for s in "" "--stateful"; do
    out=$(./x_state $BASE --count $N --work-cost 1000 --rounds 2 $s)
    row "${s:-无状态}" "$out"
done
echo
fi
