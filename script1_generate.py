# =============================================================================
# 脚本一：生成测试数据
# 作用：造出10万条模拟电商交易数据，按比例人工埋雷（刷单/退款/异常账户等）
# 使用方法：在终端运行 python 脚本一_生成测试数据.py
# 输出：raw_transactions.csv（当前文件夹下）
# =============================================================================

import pandas as pd
import numpy as np
import hashlib
import random
from datetime import datetime, timedelta

# ---- 安装检查提示 ----
# 如果运行报错"No module named 'pandas'"，请先在终端运行：
# pip install pandas numpy faker

print("=" * 60)
print("脚本一：正在生成测试数据，请稍候...")
print("=" * 60)

random.seed(42)
np.random.seed(42)

# ============================================================
# 基础配置
# ============================================================
TOTAL_ROWS       = 100_000   # 总行数
FRAUD_GANG_RATIO = 0.08      # 8% 团伙刷单（共享IP/设备）
REFUND_RATIO     = 0.05      # 5% 退款订单
ANOMALY_RATIO    = 0.04      # 4% 无CustomerID匿名订单
FEE_RATIO        = 0.02      # 2% 平台费用/测试订单
NORMAL_RATIO     = 1 - FRAUD_GANG_RATIO - REFUND_RATIO - ANOMALY_RATIO - FEE_RATIO

SKUS = [
    "SKU_iPhone16_128G", "SKU_iPhone16_256G", "SKU_MacBook_Air_M3",
    "SKU_AirPods_Pro2", "SKU_iPad_Mini7", "SKU_Nike_AF1_42",
    "SKU_Dyson_V15", "SKU_Sony_WH1000XM6", "SKU_Lego_42141",
    "SKU_Nintendo_Switch2", "SKU_Samsung_QN90D", "SKU_Kindle_Paperwhite"
]
PLATFORMS   = ["tmall", "jd", "shopify", "pinduoduo", "douyin"]
PAY_METHODS = ["alipay", "wechat", "creditcard", "unionpay", "applepay"]
PROMOS      = [None, None, None, "BLACK_FRIDAY_2025", "DOUBLE11_2025",
               "NEW_USER_COUPON", "VIP_DISCOUNT", "FLASH_SALE_20"]
CAMPAIGNS   = {
    "BLACK_FRIDAY_2025": "CAMP_202511_BF",
    "DOUBLE11_2025":     "CAMP_202511_D11",
    "NEW_USER_COUPON":   "CAMP_NEW_USR",
    "VIP_DISCOUNT":      "CAMP_VIP_2025",
    "FLASH_SALE_20":     "CAMP_FLASH_20",
}

START_DATE = datetime(2025, 10, 1)
END_DATE   = datetime(2025, 12, 31)

# ============================================================
# 辅助函数
# ============================================================
def random_timestamp(start=START_DATE, end=END_DATE):
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))

def dawn_timestamp():
    """凌晨 0–5 点的时间戳（刷单特征）"""
    base = random_timestamp()
    return base.replace(hour=random.randint(0, 4),
                        minute=random.randint(0, 59),
                        second=random.randint(0, 59))

def random_ip(subnet=None):
    if subnet:
        return f"{subnet}.{random.randint(1, 254)}"
    return f"{random.randint(1,223)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}"

def random_device():
    return "DEV_" + hashlib.md5(str(random.random()).encode()).hexdigest()[:8]

def gen_customer_id():
    return f"USR_{random.randint(10000, 9999999):07d}"

def gen_batch_id(ts):
    return "BATCH_" + ts.strftime("%Y%m%d") + f"_{random.randint(1,3):03d}"

rows = []

# ============================================================
# 1. 正常订单
# ============================================================
print(f"  生成正常订单（{int(TOTAL_ROWS * NORMAL_RATIO):,} 条）...")
for _ in range(int(TOTAL_ROWS * NORMAL_RATIO)):
    ts  = random_timestamp()
    sku = random.choice(SKUS)
    promo = random.choice(PROMOS)
    rows.append({
        "transaction_id":   f"TX_{len(rows)+1:08d}",
        "timestamp":        ts.strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id":      gen_customer_id(),
        "amount":           round(random.uniform(50, 5000), 2),
        "sku":              sku,
        "order_type":       "normal",
        "ip_address":       random_ip(),
        "device_id":        random_device(),
        "account_age_days": random.randint(30, 2000),
        "payment_method":   random.choice(PAY_METHODS),
        "promo_code":       promo,
        "campaign_id":      CAMPAIGNS.get(promo, None),
        "platform_source":  random.choice(PLATFORMS),
        "batch_id":         gen_batch_id(ts),
    })

# ============================================================
# 2. 团伙刷单（共享IP + 新账户 + 整数金额 + 凌晨下单）
# ============================================================
print(f"  埋雷：团伙刷单（{int(TOTAL_ROWS * FRAUD_GANG_RATIO):,} 条）...")
NUM_GANGS    = 20
gang_subnets = [f"{random.randint(1,223)}.{random.randint(0,255)}.{random.randint(0,255)}" for _ in range(NUM_GANGS)]
gang_devices = [[random_device() for _ in range(random.randint(3, 8))] for _ in range(NUM_GANGS)]

for _ in range(int(TOTAL_ROWS * FRAUD_GANG_RATIO)):
    gang_id = random.randint(0, NUM_GANGS - 1)
    ts  = dawn_timestamp()
    promo = random.choice(["BLACK_FRIDAY_2025", "DOUBLE11_2025", "FLASH_SALE_20"])
    rows.append({
        "transaction_id":   f"TX_{len(rows)+1:08d}",
        "timestamp":        ts.strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id":      gen_customer_id(),
        "amount":           float(random.choice([99, 199, 299, 399, 499, 999])),  # 整数金额特征
        "sku":              random.choice(SKUS[:4]),
        "order_type":       "normal",
        "ip_address":       random_ip(gang_subnets[gang_id]),  # 共享IP段
        "device_id":        random.choice(gang_devices[gang_id]),  # 共享设备
        "account_age_days": random.randint(0, 7),  # 新账户特征
        "payment_method":   random.choice(PAY_METHODS),
        "promo_code":       promo,
        "campaign_id":      CAMPAIGNS.get(promo),
        "platform_source":  random.choice(PLATFORMS),
        "batch_id":         gen_batch_id(ts),
    })

# ============================================================
# 3. 退款订单（负金额）
# ============================================================
print(f"  埋雷：退款订单（{int(TOTAL_ROWS * REFUND_RATIO):,} 条）...")
for _ in range(int(TOTAL_ROWS * REFUND_RATIO)):
    ts = random_timestamp()
    rows.append({
        "transaction_id":   f"TX_{len(rows)+1:08d}",
        "timestamp":        ts.strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id":      gen_customer_id() if random.random() > 0.1 else "",
        "amount":           round(-random.uniform(50, 3000), 2),  # 负金额
        "sku":              random.choice(SKUS),
        "order_type":       "refund",
        "ip_address":       random_ip(),
        "device_id":        random_device(),
        "account_age_days": random.randint(1, 500),
        "payment_method":   random.choice(PAY_METHODS),
        "promo_code":       None,
        "campaign_id":      None,
        "platform_source":  random.choice(PLATFORMS),
        "batch_id":         gen_batch_id(ts),
    })

# ============================================================
# 4. 匿名订单（无CustomerID）
# ============================================================
print(f"  埋雷：匿名/异常订单（{int(TOTAL_ROWS * ANOMALY_RATIO):,} 条）...")
for _ in range(int(TOTAL_ROWS * ANOMALY_RATIO)):
    ts = random_timestamp()
    order_type = random.choice(["normal", "refund", "reversal"])
    rows.append({
        "transaction_id":   f"TX_{len(rows)+1:08d}",
        "timestamp":        ts.strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id":      "",  # 空CustomerID
        "amount":           round(random.uniform(-500, 2000), 2),
        "sku":              random.choice(SKUS),
        "order_type":       order_type,
        "ip_address":       random_ip(),
        "device_id":        random_device(),
        "account_age_days": random.randint(0, 100),
        "payment_method":   random.choice(PAY_METHODS),
        "promo_code":       None,
        "campaign_id":      None,
        "platform_source":  random.choice(PLATFORMS),
        "batch_id":         gen_batch_id(ts),
    })

# ============================================================
# 5. 平台费用 / 测试订单
# ============================================================
print(f"  生成平台费用/测试订单（{int(TOTAL_ROWS * FEE_RATIO):,} 条）...")
for _ in range(int(TOTAL_ROWS * FEE_RATIO)):
    ts  = random_timestamp()
    ot  = random.choice(["fee", "test"])
    rows.append({
        "transaction_id":   f"TX_{len(rows)+1:08d}",
        "timestamp":        ts.strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id":      "PLATFORM" if ot == "fee" else "TEST_ACCOUNT",
        "amount":           round(random.uniform(0.01, 500), 2),
        "sku":              "SKU_PLATFORM_FEE" if ot == "fee" else "SKU_TEST_ITEM",
        "order_type":       ot,
        "ip_address":       "10.0.0.1",
        "device_id":        "DEV_PLATFORM_SYS",
        "account_age_days": 9999,
        "payment_method":   "internal",
        "promo_code":       None,
        "campaign_id":      None,
        "platform_source":  "internal",
        "batch_id":         gen_batch_id(ts),
    })

# ============================================================
# 打乱顺序，写入CSV
# ============================================================
print("\n  打乱数据顺序并写入文件...")
random.shuffle(rows)
df = pd.DataFrame(rows)
df.to_csv("raw_transactions.csv", index=False, encoding="utf-8-sig")

# ============================================================
# 统计汇报
# ============================================================
print("\n" + "=" * 60)
print("✅ 数据生成完成！")
print("=" * 60)
print(f"  输出文件：raw_transactions.csv")
print(f"  总行数  ：{len(df):,} 条")
print(f"  文件大小：约 {df.memory_usage(deep=True).sum() / 1024 / 1024:.1f} MB（内存估算）")
print()
print("  各类订单分布：")
for ot, cnt in df["order_type"].value_counts().items():
    print(f"    {ot:12s}: {cnt:6,} 条  ({cnt/len(df)*100:.1f}%)")
print()
print("  数据预览（前3行）：")
print(df[["transaction_id","timestamp","customer_id","amount","order_type"]].head(3).to_string(index=False))
print()
print("  ➡️  下一步：运行 脚本二_数据处理_Ingest.py")
