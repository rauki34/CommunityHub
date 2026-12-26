#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""准备 CommunityHub 压测数据：秒杀券库存、登录 token、商铺缓存、tokens.csv"""
import argparse
import json
import socket
import subprocess
import sys
import time


class Redis:
    def __init__(self, host, port):
        self.sock = socket.create_connection((host, port), timeout=10)
        self.f = self.sock.makefile("rb")

    def cmd(self, *args):
        parts = [b"*%d\r\n" % len(args)]
        for a in args:
            b = str(a).encode("utf-8")
            parts.append(b"$%d\r\n%s\r\n" % (len(b), b))
        self.sock.sendall(b"".join(parts))
        return self._read()

    def _read(self):
        line = self.f.readline()
        if not line:
            raise RuntimeError("Redis 连接已关闭")
        prefix, body = line[:1], line[1:-2]
        if prefix == b"+":
            return body.decode("utf-8", "replace")
        if prefix == b"-":
            raise RuntimeError("Redis 错误: " + body.decode("utf-8", "replace"))
        if prefix == b":":
            return int(body)
        if prefix == b"$":
            n = int(body)
            if n == -1:
                return None
            data = self.f.read(n + 2)[:-2]
            return data.decode("utf-8", "replace")
        if prefix == b"*":
            n = int(body)
            return None if n == -1 else [self._read() for _ in range(n)]
        raise RuntimeError("未知 RESP 类型: %r" % prefix)

    def close(self):
        try:
            self.f.close()
            self.sock.close()
        except Exception:
            pass


def mysql_exec(mysql_bin, host, port, user, password, db, sql):
    cmd = [mysql_bin, "-h", host, "-P", str(port), "-u", user, "--default-character-set=utf8mb4", "--batch", "--raw", "-N"]
    if password:
        cmd.append("-p" + password)
    cmd += [db, "-e", sql]
    return subprocess.check_output(cmd).decode("utf-8")


def main():
    p = argparse.ArgumentParser(description="准备 CommunityHub JMeter 压测数据")
    p.add_argument("--mysql-bin", default="mysql", help="mysql 客户端可执行文件")
    p.add_argument("--mysql-host", default="127.0.0.1")
    p.add_argument("--mysql-port", type=int, default=3306)
    p.add_argument("--mysql-user", default="root")
    p.add_argument("--mysql-password", default="")
    p.add_argument("--db", default="dingping")
    p.add_argument("--redis-host", default="127.0.0.1")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--voucher", type=int, default=888, help="秒杀券 id（需为 tb_voucher 中 type=1 的券）")
    p.add_argument("--stock", type=int, default=100)
    p.add_argument("--users", type=int, default=300)
    p.add_argument("--repeat", type=int, default=5, help="每个 token 在 tokens.csv 中重复的行数")
    p.add_argument("--out", default="loadtest/tokens.csv")
    args = p.parse_args()

    v = args.voucher
    sql = f"""
INSERT IGNORE INTO tb_voucher (id, shop_id, title, sub_title, rules, pay_value, actual_value, type, status, create_time, update_time)
VALUES ({v}, 1, '压测秒杀券', '限量秒杀', '每人限购1份', 1000, 2000, 1, 1, NOW(), NOW());
INSERT INTO tb_seckill_voucher (voucher_id, stock, create_time, begin_time, end_time, update_time)
VALUES ({v}, {args.stock}, NOW(), DATE_SUB(NOW(), INTERVAL 1 DAY), DATE_ADD(NOW(), INTERVAL 1 DAY), NOW())
ON DUPLICATE KEY UPDATE stock = VALUES(stock), begin_time = VALUES(begin_time), end_time = VALUES(end_time);
DELETE FROM tb_voucher_order WHERE voucher_id = {v};
DELETE FROM tb_shop_hot_event;
SELECT id, name, type_id, images, area, address, x, y, avg_price, sold, comments, score, open_hours FROM tb_shop;
"""
    rows = [line.split("\t") for line in mysql_exec(
        args.mysql_bin, args.mysql_host, args.mysql_port, args.mysql_user,
        args.mysql_password, args.db, sql).splitlines() if line.strip()]

    redis = Redis(args.redis_host, args.redis_port)
    try:
        # 清理热榜桶/快照/去重键与秒杀 Outbox
        hot_keys = redis.cmd("KEYS", "hot:*") or []
        if hot_keys:
            redis.cmd("DEL", *hot_keys)
        # 注意：不要删除 stream.orders，否则会连带删除 RocketMQ 中继的消费者组；
        # 历史消息已在消费后 ACK，重置只清理本次业务相关状态即可
        redis.cmd("DEL", f"seckill:order:{v}")
        redis.cmd("SET", f"seckill:stock:{v}", args.stock)

        # 登录 token（RefreshTokenInterceptor 读取 login:token:{token} hash）
        tokens = []
        for i in range(1, args.users + 1):
            token = "loadtoken%04d" % i
            tokens.append(token)
            key = "login:token:" + token
            redis.cmd("HSET", key, "id", 10000 + i, "nickName", "load-user-%d" % i)
            redis.cmd("EXPIRE", key, 7200)

        # 预热商铺逻辑过期缓存（L2）
        expire_at = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() + 3600))
        warmed = 0
        for p in rows:
            if len(p) < 13:
                continue
            obj = {
                "id": int(p[0]), "name": p[1], "typeId": int(p[2]), "images": p[3], "area": p[4],
                "address": p[5], "x": float(p[6]), "y": float(p[7]),
                "avgPrice": int(p[8]) if p[8] not in ("NULL", "") else None,
                "sold": int(p[9]), "comments": int(p[10]), "score": int(p[11]), "openHours": p[12],
            }
            val = json.dumps({"data": obj, "expireTime": expire_at}, ensure_ascii=False)
            redis.cmd("SET", "cache:shop:%d" % obj["id"], val)
            warmed += 1
    finally:
        redis.close()

    with open(args.out, "w", encoding="utf-8", newline="") as f:
        for t in tokens:
            for _ in range(args.repeat):
                f.write(t + "\n")

    print("准备完成：voucher=%d stock=%d users=%d 重复=%d 商铺缓存=%d out=%s"
          % (v, args.stock, args.users, args.repeat, warmed, args.out))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("准备失败:", e, file=sys.stderr)
        sys.exit(1)
