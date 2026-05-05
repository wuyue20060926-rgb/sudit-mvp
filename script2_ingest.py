# =============================================================================
# 脚本二：数据处理流程（Ingest Agent）
# 作用：读取raw_transactions.csv，完成4步处理，输出到processed/文件夹
#   ① 数据清洗与标准化
#   ② 特征工程（风险特征计算）
#   ③ 数据血缘锚定（SHA-256哈希）
#   ④ 四轨分流（主轨/异常/费用/摘要）
# 使用方法：python 脚本二_数据处理_Ingest.py
# 输出：processed/ 文件夹下4个CSV文件 + SQLite数据库
# =============================================================================

import pandas as pd
import numpy as np
import hashlib
import sqlite3
import os
import json
from datetime import datetime

print("=" * 60)
print("脚本二：Ingest Agent 数据处理流程")
print("=" * 60)

# ============================================================
# 配置
# ============================================================
INPUT_FILE  = "raw_transactions.csv"
OUTPUT_DIR  = "processed"
DB_FILE     = "audit_mvp.db"
BATCH_ID    = "BATCH_PROCESS_" + datetime.now().strftime("%Y%m%d_%H%M%S")

os.makedirs(OUTPUT_DIR, exist_ok=True)

# ============================================================
# 读取数据
# ============================================================
print(f"\n[读取] 正在读取 {INPUT_FILE}...")
if not os.path.exists(INPUT_FILE):
    print(f"❌ 错误：找不到 {INPUT_FILE}")
    print("   请先运行 脚本一_生成测试数据.py")
    exit(1)

df = pd.read_csv(INPUT_FILE, dtype=str)  # 全部读为字符串，避免类型自动推断错误
original_count = len(df)
print(f"   读入 {original_count:,} 行数据")

# ============================================================
# STEP 1：数据清洗与标准化
# ============================================================
print("\n[步骤1] 数据清洗与标准化...")

# 记录原始行号（用于血缘追溯）
df["source_row"] = df.index + 2  # +2 因为CSV有表头，行号从2开始

# 清理空白字符
for col in df.columns:
    df[col] = df[col].astype(str).str.strip()

# 统一空值表示（把字符串"nan"/"None"/"" 都变成真正的NaN）
df.replace(["nan", "None", "none", "NULL", "null", ""], np.nan, inplace=True)

# customer_id：清洗
df["customer_id_missing"] = df["customer_id"].isna().astype(int)

# amount：转数字，异常值记录
df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
invalid_amount = df["amount"].isna().sum()
if invalid_amount > 0:
    print(f"   ⚠️  发现 {invalid_amount} 条金额无法解析，已标记为异常")

# timestamp：转datetime
df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
invalid_ts = df["timestamp"].isna().sum()
if invalid_ts > 0:
    print(f"   ⚠️  发现 {invalid_ts} 条时间戳无法解析，已标记为异常")

# account_age_days：转数字
df["account_age_days"] = pd.to_numeric(df["account_age_days"], errors="coerce").fillna(-1).astype(int)

# order_type：标准化，未知类型归为异常
VALID_ORDER_TYPES = {"normal", "refund", "reversal", "fee", "test"}
df["order_type"] = df["order_type"].str.lower()
df["order_type_invalid"] = ~df["order_type"].isin(VALID_ORDER_TYPES)

# 重复订单检测
dup_mask = df.duplicated(subset=["transaction_id"], keep="first")
df["is_duplicate"] = dup_mask.astype(int)
dup_count = dup_mask.sum()
if dup_count > 0:
    print(f"   ⚠️  发现 {dup_count} 条重复transaction_id")

print(f"   ✓ 清洗完成，有效行数：{(~df['amount'].isna()).sum():,}")

# ============================================================
# STEP 2：特征工程
# ============================================================
print("\n[步骤2] 特征工程...")

# ---- 2.1 时间特征 ----
df["hour"]     = df["timestamp"].dt.hour
df["is_dawn"]  = ((df["hour"] >= 0) & (df["hour"] <= 5)).astype(int)  # 凌晨标记
df["is_weekend"] = (df["timestamp"].dt.dayofweek >= 5).astype(int)

# ---- 2.2 金额特征 ----
df["amount_abs"]       = df["amount"].abs()
df["is_round_amount"]  = (df["amount_abs"] % 100 == 0).astype(int)  # 整数百元
df["is_negative_amount"] = (df["amount"] < 0).astype(int)

# ---- 2.3 账户年龄分组 ----
# 0=未知, 1=新账户(0-7天), 2=较新(8-30天), 3=正常(31-180天), 4=老用户(>180天)
def age_group(days):
    if days < 0:   return 0
    if days <= 7:  return 1
    if days <= 30: return 2
    if days <= 180: return 3
    return 4

df["account_age_group"] = df["account_age_days"].apply(age_group)
df["is_new_account"]    = (df["account_age_group"] == 1).astype(int)

# ---- 2.4 IP共享特征（同IP下的不同账户数） ----
print("   计算IP共享计数...")
ip_customer_count = (
    df[df["customer_id"].notna()]
    .groupby("ip_address")["customer_id"]
    .nunique()
    .rename("shared_ip_count")
)
df = df.join(ip_customer_count, on="ip_address", how="left")
df["shared_ip_count"] = df["shared_ip_count"].fillna(1).astype(int)
df["is_shared_ip"]    = (df["shared_ip_count"] >= 5).astype(int)  # 阈值：5个以上账户共享同一IP

# ---- 2.5 设备共享特征 ----
print("   计算设备共享计数...")
dev_customer_count = (
    df[df["customer_id"].notna()]
    .groupby("device_id")["customer_id"]
    .nunique()
    .rename("shared_device_count")
)
df = df.join(dev_customer_count, on="device_id", how="left")
df["shared_device_count"] = df["shared_device_count"].fillna(1).astype(int)
df["is_shared_device"]    = (df["shared_device_count"] >= 3).astype(int)

# ---- 2.6 初步风险评分（规则打分，0-10） ----
print("   计算初步风险评分...")
df["risk_score_raw"] = (
    df["is_dawn"]           * 2.0 +
    df["is_round_amount"]   * 1.5 +
    df["is_new_account"]    * 2.5 +
    df["is_shared_ip"]      * 3.0 +
    df["is_shared_device"]  * 2.5 +
    df["customer_id_missing"] * 1.5
)
# 归一化到 0-1
max_possible = 13.0
df["risk_score"] = (df["risk_score_raw"] / max_possible).round(4)

# ---- 2.7 风险标签（用于Pattern Agent） ----
def gen_risk_tags(row):
    tags = []
    if row["is_new_account"]:       tags.append("new_account")
    if row["is_dawn"]:              tags.append("dawn_order")
    if row["is_round_amount"]:      tags.append("round_amount")
    if row["is_shared_ip"]:         tags.append("shared_ip")
    if row["is_shared_device"]:     tags.append("shared_device")
    if row["customer_id_missing"]:  tags.append("missing_customer_id")
    if row["is_negative_amount"]:   tags.append("negative_amount")
    return "|".join(tags) if tags else "none"

df["risk_tags"] = df.apply(gen_risk_tags, axis=1)

print(f"   ✓ 特征工程完成")
print(f"   高风险(>=0.6)：{(df['risk_score'] >= 0.6).sum():,} 条")
print(f"   中风险(0.3-0.6)：{((df['risk_score'] >= 0.3) & (df['risk_score'] < 0.6)).sum():,} 条")
print(f"   低风险(<0.3)：{(df['risk_score'] < 0.3).sum():,} 条")

# ============================================================
# STEP 3：数据血缘锚定（SHA-256哈希指纹）
# ============================================================
print("\n[步骤3] 数据血缘锚定（生成SHA-256哈希）...")

def make_hash(row):
    """对每行核心字段生成哈希，确保数据可追溯"""
    core = f"{row['transaction_id']}|{row['timestamp']}|{row['amount']}|{row['customer_id']}|{row['sku']}"
    return hashlib.sha256(core.encode("utf-8")).hexdigest()

df["row_hash"]      = df.apply(make_hash, axis=1)
df["process_batch"] = BATCH_ID
df["processed_at"]  = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

print(f"   ✓ 已为 {len(df):,} 行生成唯一哈希指纹")

# ============================================================
# STEP 4：四轨分流
# ============================================================
print("\n[步骤4] 四轨分流...")

# 轨道判定逻辑
def assign_track(row):
    # 费用/测试轨道
    if row["order_type"] in ["fee", "test"]:
        return "fee_test"
    # 异常轨道：无CustomerID 或 退货/冲销 或 金额无效
    if row["customer_id_missing"] == 1:
        return "anomaly"
    if row["order_type"] in ["refund", "reversal"]:
        return "anomaly"
    if pd.isna(row["amount"]):
        return "anomaly"
    if row["is_duplicate"] == 1:
        return "anomaly"
    # 主轨道：CustomerID完整、正常商品
    if row["order_type"] == "normal":
        return "main"
    # 其余归入异常
    return "anomaly"

df["track"] = df.apply(assign_track, axis=1)

# 分轨
main_df     = df[df["track"] == "main"].copy()
anomaly_df  = df[df["track"] == "anomaly"].copy()
fee_df      = df[df["track"] == "fee_test"].copy()

# 摘要轨（统计信息）
summary = {
    "process_batch":       BATCH_ID,
    "processed_at":        datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    "total_rows":          int(len(df)),
    "main_track_count":    int(len(main_df)),
    "anomaly_track_count": int(len(anomaly_df)),
    "fee_test_track_count":int(len(fee_df)),
    "high_risk_count":     int((df["risk_score"] >= 0.6).sum()),
    "medium_risk_count":   int(((df["risk_score"] >= 0.3) & (df["risk_score"] < 0.6)).sum()),
    "low_risk_count":      int((df["risk_score"] < 0.3).sum()),
    "missing_customer_id": int(df["customer_id_missing"].sum()),
    "duplicate_count":     int(df["is_duplicate"].sum()),
    "dawn_orders":         int(df["is_dawn"].sum()),
    "shared_ip_orders":    int(df["is_shared_ip"].sum()),
    "new_account_orders":  int(df["is_new_account"].sum()),
}

print(f"   主轨道   ：{len(main_df):,} 条")
print(f"   异常轨道 ：{len(anomaly_df):,} 条")
print(f"   费用轨道 ：{len(fee_df):,} 条")

# ============================================================
# 写出文件
# ============================================================
print("\n[写出] 保存处理结果...")

# 时间戳转回字符串（CSV输出）
for d in [df, main_df, anomaly_df, fee_df]:
    d["timestamp"] = d["timestamp"].astype(str)

main_df.to_csv(   f"{OUTPUT_DIR}/ingest_main.csv",     index=False, encoding="utf-8-sig")
anomaly_df.to_csv(f"{OUTPUT_DIR}/ingest_anomaly.csv",  index=False, encoding="utf-8-sig")
fee_df.to_csv(    f"{OUTPUT_DIR}/ingest_fee_test.csv", index=False, encoding="utf-8-sig")

with open(f"{OUTPUT_DIR}/ingest_summary.json", "w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)

# ============================================================
# 写入SQLite数据库
# ============================================================
print(f"[数据库] 写入 {DB_FILE}...")

conn = sqlite3.connect(DB_FILE)

# 主轨道数据
main_df.to_sql("ingest_main", conn, if_exists="replace", index=False)

# 异常轨道
anomaly_df.to_sql("ingest_anomaly", conn, if_exists="replace", index=False)

# 高风险账户视图（核心：实时刷新用）
high_risk = main_df[main_df["risk_score"] >= 0.6][[
    "customer_id", "transaction_id", "timestamp", "amount",
    "risk_score", "risk_tags", "ip_address", "device_id",
    "account_age_days", "shared_ip_count", "shared_device_count",
    "process_batch", "processed_at"
]].sort_values("risk_score", ascending=False)

high_risk.to_sql("high_risk_accounts", conn, if_exists="replace", index=False)

# 摘要表
summary_df = pd.DataFrame([summary])
summary_df.to_sql("process_summary", conn, if_exists="append", index=False)

# 创建索引（加速查询）
conn.execute("CREATE INDEX IF NOT EXISTS idx_customer ON ingest_main(customer_id)")
conn.execute("CREATE INDEX IF NOT EXISTS idx_risk ON ingest_main(risk_score)")
conn.execute("CREATE INDEX IF NOT EXISTS idx_ip ON ingest_main(ip_address)")
conn.commit()
conn.close()

# ============================================================
# 完成报告
# ============================================================
print("\n" + "=" * 60)
print("✅ 数据处理完成！")
print("=" * 60)
print(f"  输出文件：")
print(f"    processed/ingest_main.csv        （主轨道，{len(main_df):,} 条）")
print(f"    processed/ingest_anomaly.csv     （异常轨道，{len(anomaly_df):,} 条）")
print(f"    processed/ingest_fee_test.csv    （费用/测试，{len(fee_df):,} 条）")
print(f"    processed/ingest_summary.json   （摘要）")
print(f"    {DB_FILE}             （SQLite数据库）")
print()
print(f"  高风险账户：{len(high_risk):,} 条（已写入数据库 high_risk_accounts 表）")
print()
print("  ➡️  下一步：运行 脚本三_自动监听.py")
