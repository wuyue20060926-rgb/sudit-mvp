# =============================================================================
# 脚本三：自动监听（模拟实时数据流）
# 作用：
#   - 监听 inbox/ 文件夹，有新CSV就自动触发脚本二的处理流程
#   - 处理完写入SQLite，实时刷新高风险账户表
#   - 同时模拟每30秒生成一批新数据（模拟数据源持续流入）
# 使用方法：python 脚本三_自动监听.py
#   停止：按 Ctrl+C
# =============================================================================

import pandas as pd
import numpy as np
import hashlib
import sqlite3
import os
import json
import shutil
import time
import random
from datetime import datetime, timedelta

# ============================================================
# 安装检查
# ============================================================
try:
    from watchdog.observers import Observer
    from watchdog.events import FileSystemEventHandler
    WATCHDOG_AVAILABLE = True
except ImportError:
    WATCHDOG_AVAILABLE = False

print("=" * 60)
print("脚本三：自动监听 & 实时处理管道")
print("=" * 60)

if not WATCHDOG_AVAILABLE:
    print("\n⚠️  未检测到 watchdog 库，使用轮询模式（每10秒检查一次）")
    print("   如需实时监听，可运行：pip install watchdog")
else:
    print("✓ watchdog 已安装，使用文件系统事件监听")

# ============================================================
# 目录配置
# ============================================================
INBOX_DIR    = "inbox"       # 放新CSV的收件箱
PROCESSED_DIR= "processed"  # 处理结果
ARCHIVE_DIR  = "archive"     # 处理完的文件归档
DB_FILE      = "audit_mvp.db"
SIMULATE_INTERVAL = 5     # 每隔多少秒模拟一批新数据

for d in [INBOX_DIR, PROCESSED_DIR, ARCHIVE_DIR]:
    os.makedirs(d, exist_ok=True)

# ============================================================
# 核心处理函数（和脚本二逻辑相同，封装为函数）
# ============================================================
def process_csv(filepath):
    """处理一个CSV文件，返回摘要字典"""
    filename = os.path.basename(filepath)
    batch_id = "BATCH_AUTO_" + datetime.now().strftime("%Y%m%d_%H%M%S")
    print(f"\n{'─'*50}")
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 开始处理：{filename}")

    df = pd.read_csv(filepath, dtype=str)
    print(f"  读入 {len(df):,} 行")

    # -- 清洗 --
    for col in df.columns:
        df[col] = df[col].astype(str).str.strip()
    df.replace(["nan","None","none","NULL","null",""], np.nan, inplace=True)

    df["source_row"] = df.index + 2
    df["customer_id_missing"] = df["customer_id"].isna().astype(int)
    df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    df["account_age_days"] = pd.to_numeric(df["account_age_days"], errors="coerce").fillna(-1).astype(int)
    df["order_type"] = df["order_type"].astype(str).str.lower()
    df["is_duplicate"] = df.duplicated(subset=["transaction_id"], keep="first").astype(int)

    # -- 特征工程 --
    df["hour"]            = df["timestamp"].dt.hour
    df["is_dawn"]         = ((df["hour"] >= 0) & (df["hour"] <= 5)).astype(int)
    df["is_round_amount"] = (df["amount"].abs() % 100 == 0).astype(int)
    df["is_new_account"]  = (df["account_age_days"].between(0, 7)).astype(int)
    df["is_negative_amount"] = (df["amount"] < 0).astype(int)

    ip_count = df[df["customer_id"].notna()].groupby("ip_address")["customer_id"].nunique().rename("shared_ip_count")
    df = df.join(ip_count, on="ip_address", how="left")
    df["shared_ip_count"] = df["shared_ip_count"].fillna(1).astype(int)
    df["is_shared_ip"] = (df["shared_ip_count"] >= 5).astype(int)

    dev_count = df[df["customer_id"].notna()].groupby("device_id")["customer_id"].nunique().rename("shared_device_count")
    df = df.join(dev_count, on="device_id", how="left")
    df["shared_device_count"] = df["shared_device_count"].fillna(1).astype(int)
    df["is_shared_device"] = (df["shared_device_count"] >= 3).astype(int)

    df["risk_score"] = ((
        df["is_dawn"] * 2.0 +
        df["is_round_amount"] * 1.5 +
        df["is_new_account"] * 2.5 +
        df["is_shared_ip"] * 3.0 +
        df["is_shared_device"] * 2.5 +
        df["customer_id_missing"] * 1.5
    ) / 13.0).round(4)

    def gen_tags(row):
        t = []
        if row["is_new_account"]:      t.append("new_account")
        if row["is_dawn"]:             t.append("dawn_order")
        if row["is_round_amount"]:     t.append("round_amount")
        if row["is_shared_ip"]:        t.append("shared_ip")
        if row["is_shared_device"]:    t.append("shared_device")
        if row["customer_id_missing"]: t.append("missing_customer_id")
        if row["is_negative_amount"]:  t.append("negative_amount")
        return "|".join(t) if t else "none"

    df["risk_tags"] = df.apply(gen_tags, axis=1)

    # -- 血缘 --
    def make_hash(r):
        core = f"{r['transaction_id']}|{r['timestamp']}|{r['amount']}|{r['customer_id']}|{r['sku']}"
        return hashlib.sha256(core.encode("utf-8")).hexdigest()
    df["row_hash"]      = df.apply(make_hash, axis=1)
    df["process_batch"] = batch_id
    df["processed_at"]  = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    df["source_file"]   = filename

    # -- 四轨分流 --
    def track(row):
        if row["order_type"] in ["fee","test"]:  return "fee_test"
        if row["customer_id_missing"] == 1:       return "anomaly"
        if row["order_type"] in ["refund","reversal"]: return "anomaly"
        if pd.isna(row["amount"]):                return "anomaly"
        if row["is_duplicate"] == 1:              return "anomaly"
        if row["order_type"] == "normal":         return "main"
        return "anomaly"

    df["track"] = df.apply(track, axis=1)
    main_df    = df[df["track"] == "main"]
    anomaly_df = df[df["track"] == "anomaly"]
    fee_df     = df[df["track"] == "fee_test"]

    # -- 写入数据库 --
    conn = sqlite3.connect(DB_FILE)

    ts_str = df["timestamp"].astype(str)

    # 追加主轨道（不替换，累积）
    main_out = main_df.copy()
    main_out["timestamp"] = ts_str[main_out.index]
    main_out.to_sql("ingest_main", conn, if_exists="append", index=False)

    anomaly_out = anomaly_df.copy()
    anomaly_out["timestamp"] = ts_str[anomaly_out.index]
    anomaly_out.to_sql("ingest_anomaly", conn, if_exists="append", index=False)

    # 高风险账户表：替换（始终保存最新状态）
    all_main = pd.read_sql("SELECT * FROM ingest_main", conn) if _table_exists(conn, "ingest_main") else main_out

    # 重新计算全局高风险
    high_risk_cols = ["customer_id","transaction_id","timestamp","amount",
                      "risk_score","risk_tags","ip_address","device_id",
                      "account_age_days","shared_ip_count","shared_device_count",
                      "process_batch","processed_at"]
    existing_cols = [c for c in high_risk_cols if c in all_main.columns]
    high_risk = all_main[all_main["risk_score"].astype(float) >= 0.6][existing_cols]
    high_risk_sorted = high_risk.sort_values("risk_score", ascending=False)
    high_risk_sorted.to_sql("high_risk_accounts", conn, if_exists="replace", index=False)

    # 摘要
    summary = {
        "process_batch": batch_id,
        "source_file":   filename,
        "processed_at":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "total_rows":    int(len(df)),
        "main_count":    int(len(main_df)),
        "anomaly_count": int(len(anomaly_df)),
        "high_risk_count": int((df["risk_score"] >= 0.6).sum()),
        "cumulative_high_risk": int(len(high_risk_sorted)),
    }
    pd.DataFrame([summary]).to_sql("process_summary", conn, if_exists="append", index=False)
    conn.commit()
    conn.close()

    # -- 归档源文件 --
    archive_path = os.path.join(ARCHIVE_DIR, f"{datetime.now().strftime('%Y%m%d_%H%M%S')}_{filename}")
    shutil.move(filepath, archive_path)

    print(f"  ✅ 处理完成 | 主轨道:{len(main_df):,}  异常:{len(anomaly_df):,}  高风险:{summary['high_risk_count']:,}")
    print(f"  数据库累计高风险账户：{summary['cumulative_high_risk']:,} 条")
    print(f"  文件已归档至：{archive_path}")
    return summary

def _table_exists(conn, table_name):
    cursor = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table_name,)
    )
    return cursor.fetchone() is not None

# ============================================================
# 模拟数据生成（每隔N秒往inbox投一批新数据）
# ============================================================
SKUS = ["SKU_iPhone16_128G","SKU_AirPods_Pro2","SKU_Nike_AF1_42","SKU_Dyson_V15","SKU_Lego_42141"]
PLATFORMS = ["tmall","jd","shopify"]
PAY_METHODS = ["alipay","wechat","creditcard"]

def simulate_new_batch(batch_num):
    """模拟生成一小批新到的交易数据（200-500条），投入inbox"""
    n = random.randint(200, 500)
    rows = []

    # 少量埋雷
    gang_ip = f"{random.randint(1,200)}.{random.randint(0,255)}.{random.randint(0,255)}"
    gang_dev = "DEV_" + hashlib.md5(str(random.random()).encode()).hexdigest()[:8]

    for i in range(n):
        is_fraud = (random.random() < 0.1)  # 10%刷单
        ts = datetime.now() - timedelta(minutes=random.randint(0, 60))
        if is_fraud:
            ts = ts.replace(hour=random.randint(0, 4))

        cid = f"USR_{random.randint(10000,9999999):07d}"
        ot  = "normal" if random.random() > 0.08 else random.choice(["refund","fee"])
        rows.append({
            "transaction_id":   f"LIVE_{batch_num:04d}_{i:04d}",
            "timestamp":        ts.strftime("%Y-%m-%d %H:%M:%S"),
            "customer_id":      cid if random.random() > 0.03 else "",
            "amount":           float(random.choice([99,199,299])) if is_fraud else round(random.uniform(50,3000),2),
            "sku":              random.choice(SKUS),
            "order_type":       ot,
            "ip_address":       gang_ip if is_fraud else f"{random.randint(1,200)}.{random.randint(0,255)}.1.{random.randint(1,254)}",
            "device_id":        gang_dev if is_fraud else "DEV_" + hashlib.md5(str(random.random()).encode()).hexdigest()[:8],
            "account_age_days": random.randint(0,5) if is_fraud else random.randint(30,2000),
            "payment_method":   random.choice(PAY_METHODS),
            "promo_code":       "BLACK_FRIDAY_2025" if is_fraud else None,
            "campaign_id":      "CAMP_202511_BF" if is_fraud else None,
            "platform_source":  random.choice(PLATFORMS),
            "batch_id":         f"LIVE_BATCH_{batch_num:04d}",
        })

    filepath = os.path.join(INBOX_DIR, f"live_batch_{batch_num:04d}.csv")
    pd.DataFrame(rows).to_csv(filepath, index=False, encoding="utf-8-sig")
    print(f"\n[{datetime.now().strftime('%H:%M:%S')}] 📥 模拟新数据批次 #{batch_num}：{n} 条 → {filepath}")
    return filepath

# ============================================================
# 监听处理器（watchdog模式）
# ============================================================
if WATCHDOG_AVAILABLE:
    class InboxHandler(FileSystemEventHandler):
        def on_created(self, event):
            if not event.is_directory and event.src_path.endswith(".csv"):
                time.sleep(0.5)  # 等文件写完
                process_csv(event.src_path)

# ============================================================
# 主循环
# ============================================================
print(f"\n监听目录：{os.path.abspath(INBOX_DIR)}")
print(f"数据库  ：{os.path.abspath(DB_FILE)}")
print(f"模拟间隔：每 {SIMULATE_INTERVAL} 秒生成一批新数据")
print(f"\n按 Ctrl+C 停止\n")
print("─" * 50)

# 先处理inbox里已有的文件
existing = [f for f in os.listdir(INBOX_DIR) if f.endswith(".csv")]
if existing:
    print(f"发现 {len(existing)} 个已有文件，先处理...")
    for f in existing:
        process_csv(os.path.join(INBOX_DIR, f))

batch_num = 1
try:
    if WATCHDOG_AVAILABLE:
        observer = Observer()
        observer.schedule(InboxHandler(), INBOX_DIR, recursive=False)
        observer.start()

    while True:
        # 模拟新数据批次
        simulate_new_batch(batch_num)
        batch_num += 1

        if not WATCHDOG_AVAILABLE:
            # 轮询模式：检查inbox
            for f in os.listdir(INBOX_DIR):
                if f.endswith(".csv"):
                    process_csv(os.path.join(INBOX_DIR, f))

        # 打印当前数据库状态
        if os.path.exists(DB_FILE):
            conn = sqlite3.connect(DB_FILE)
            if _table_exists(conn, "high_risk_accounts"):
                hr_count = pd.read_sql("SELECT COUNT(*) as cnt FROM high_risk_accounts", conn).iloc[0,0]
                total    = pd.read_sql("SELECT COUNT(*) as cnt FROM ingest_main", conn).iloc[0,0]
                print(f"  [数据库] 累计处理：{total:,} 条 | 高风险账户：{hr_count:,} 条")
            conn.close()

        print(f"  ⏳ 等待 {SIMULATE_INTERVAL} 秒后下一批...")
        time.sleep(SIMULATE_INTERVAL)

except KeyboardInterrupt:
    print("\n\n" + "=" * 60)
    print("✅ 已停止监听")
    if WATCHDOG_AVAILABLE:
        observer.stop()
        observer.join()

    # 最终统计
    if os.path.exists(DB_FILE):
        conn = sqlite3.connect(DB_FILE)
        print("\n最终数据库状态：")
        for table in ["ingest_main","ingest_anomaly","high_risk_accounts","process_summary"]:
            if _table_exists(conn, table):
                cnt = pd.read_sql(f"SELECT COUNT(*) as c FROM {table}", conn).iloc[0,0]
                print(f"  表 {table:30s}: {cnt:,} 条")
        conn.close()
    print("=" * 60)
