#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""解析 JMeter JTL（CSV）输出各接口的吞吐、延迟分位与业务结果分布。

用法: python loadtest/parse_result.py loadtest/result.jtl
"""
import collections
import csv
import sys


def pct(sorted_vals, q):
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, round((len(sorted_vals) - 1) * q))
    return sorted_vals[idx]


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "loadtest/result.jtl"
    with open(path, encoding="utf-8", errors="ignore") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        print("JTL 为空:", path)
        sys.exit(1)

    by = collections.OrderedDict()
    for r in rows:
        by.setdefault(r["label"], []).append(r)

    has_biz = any((r.get("responseMessage") or "").strip() for r in rows)
    if not has_biz:
        print("提示: JTL 中没有 responseMessage 业务结果，请使用带业务响应断言的 loadtest/communityhub.jmx 运行\n")

    for label, rs in by.items():
        elapsed = sorted(int(r["elapsed"]) for r in rs)
        ts = [int(r["timeStamp"]) for r in rs]
        start = min(ts)
        end = max(int(r["timeStamp"]) + int(r["elapsed"]) for r in rs)
        dur = max((end - start) / 1000.0, 1e-9)
        codes = collections.Counter(r["responseCode"] for r in rs)
        errors = sum(1 for r in rs if r.get("success", "true").lower() != "true")
        per_sec = collections.Counter(int(r["timeStamp"]) // 1000 for r in rs)
        avg_conc = sum(elapsed) / 1000.0 / dur
        print("接口: %s" % label)
        print("  样本 %d | JMeter 错误 %d (%.2f%%) | HTTP %s" % (len(rs), errors, errors * 100.0 / len(rs), dict(codes)))
        print("  时长 %.2fs | 吞吐 %.1f/s | 峰值 %d/s | 平均并发 %.1f" % (dur, len(rs) / dur, max(per_sec.values()), avg_conc))
        print("  延迟(ms): min %d | p50 %d | p90 %d | p95 %d | p99 %d | max %d"
              % (elapsed[0], pct(elapsed, .5), pct(elapsed, .9), pct(elapsed, .95), pct(elapsed, .99), elapsed[-1]))
        biz = collections.Counter((r.get("responseMessage") or "").strip() or "UNLABELED" for r in rs)
        print("  业务结果: %s" % dict(biz))
        print()


if __name__ == "__main__":
    main()
