# =============================================================================
# 脚本一 v2：生成多表规范化测试数据
# 根据《刷单风险模式数据需求清单》补充所有缺失字段，拆分为9张独立CSV表
# 输出目录：data_tables/
# 运行方式：python script1_generate_v2.py
# =============================================================================

import pandas as pd
import numpy as np
import hashlib
import random
import os
from datetime import datetime, timedelta

print("=" * 60)
print("脚本一 v2：多表规范化数据生成")
print("=" * 60)

random.seed(42)
np.random.seed(42)

OUT = "data_tables"
os.makedirs(OUT, exist_ok=True)

# ── 规模配置 ──────────────────────────────────────────
N_USERS      = 8_000
N_MERCHANTS  = 300
N_ORDERS     = 100_000
N_DEVICES    = 6_000

# ── 埋雷比例 ─────────────────────────────────────────
SKIM_RATIO   = 0.08   # 刷单团伙
FAKE_RATIO   = 0.05   # 空包/虚假物流
ARBI_RATIO   = 0.04   # 优惠券套利
REFUND_RATIO = 0.05   # 异常退款

START = datetime(2025, 10, 1)
END   = datetime(2025, 12, 31)

SKUS        = ["SKU_iPhone16","SKU_MacBook","SKU_AirPods","SKU_Nike_AF1","SKU_Dyson_V15","SKU_Lego","SKU_Switch2","SKU_Sony_XM6","SKU_Kindle","SKU_Huawei_P70"]
CATEGORIES  = ["3C数码","运动户外","家用电器","玩具","图书","美妆","服装","食品"]
PLATFORMS   = ["tmall","jd","shopify","pinduoduo","douyin"]
PAY_TOOLS   = ["alipay","wechat","creditcard","unionpay","applepay"]
CARRIERS    = ["SF","YTO","ZTO","YUNDA","JD_LOGISTICS","BEST"]
PROVINCES   = ["广东","浙江","江苏","北京","上海","四川","湖南","湖北","河南","山东"]
CITIES      = {"广东":["广州","深圳","东莞"],"浙江":["杭州","宁波","温州"],"江苏":["南京","苏州","无锡"],"北京":["北京"],"上海":["上海"],"四川":["成都","绵阳"],"湖南":["长沙","株洲"],"湖北":["武汉","宜昌"],"河南":["郑州","洛阳"],"山东":["济南","青岛"]}

def ts_rand(start=START, end=END):
    return start + timedelta(seconds=random.randint(0, int((end-start).total_seconds())))

def dawn_ts():
    t = ts_rand()
    return t.replace(hour=random.randint(0,4), minute=random.randint(0,59))

def fmt(t):
    return t.strftime("%Y-%m-%d %H:%M:%S") if t else ""

def md5(s):
    return hashlib.md5(str(s).encode()).hexdigest()

def sha(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:16]

def rand_ip(subnet=None):
    if subnet:
        return f"{subnet}.{random.randint(1,254)}"
    return f"{random.randint(1,223)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}"

def rand_phone():
    prefixes = ["138","139","150","151","152","158","159","186","187","188","189","176","177","178"]
    return random.choice(prefixes) + str(random.randint(10000000,99999999))

# ── 团伙参数（预先生成，供多表复用） ──────────────────
N_GANGS = 20
gang_subnets = [f"{random.randint(1,200)}.{random.randint(0,255)}.{random.randint(0,255)}" for _ in range(N_GANGS)]
gang_devices = [[f"DEV_{md5(f'gang{g}_{i}')[:8]}" for i in range(random.randint(4,8))] for g in range(N_GANGS)]
gang_merchants = random.sample(range(N_MERCHANTS), min(5, N_MERCHANTS))  # 团伙绑定的商家

# ═══════════════════════════════════════════════════════
# 表1：user_account — 用户账号表
# ═══════════════════════════════════════════════════════
print("\n[1/9] 生成 user_account 表...")
users = []
for i in range(N_USERS):
    is_fraud = (i < int(N_USERS * SKIM_RATIO))
    gang_id = i % N_GANGS if is_fraud else None
    reg_time = dawn_ts() if is_fraud else ts_rand()
    reg_ip = rand_ip(gang_subnets[gang_id]) if is_fraud else rand_ip()
    reg_dev = random.choice(gang_devices[gang_id]) if is_fraud else f"DEV_{md5(i)[:8]}"
    province = random.choice(PROVINCES)
    phone = rand_phone()

    users.append({
        "user_id":              f"USR_{i:07d}",
        "register_time":        fmt(reg_time),
        "register_ip":          reg_ip,
        "register_device_id":   reg_dev,
        "phone_hash":           sha(phone),
        "email_hash":           sha(f"user{i}@{'qq.com' if random.random()>0.3 else '163.com'}"),
        "real_name_status":     random.choice(["verified","unverified","failed"]),
        "account_status":       "limited" if is_fraud and random.random()>0.7 else "normal",
        "history_order_count":  random.randint(0,3) if is_fraud else random.randint(0,200),
        "history_gmv":          round(random.uniform(0,500),2) if is_fraud else round(random.uniform(0,50000),2),
        "behavior_richness_score": round(random.uniform(0,0.3),4) if is_fraud else round(random.uniform(0.3,1.0),4),
        "last_login_time":      fmt(ts_rand()),
        "id_card_hash":         sha(f"ID_{i//3}") if is_fraud else sha(f"ID_{i}"),  # 团伙共用身份证
        "student_cert_status":  random.random() < 0.15,
        "province":             province,
        "city":                 random.choice(CITIES[province]),
        "is_fraud_seed":        is_fraud,  # 仅用于验证，生产中不应有此字段
        "gang_id":              gang_id if gang_id is not None else -1,
    })

user_df = pd.DataFrame(users)
user_df.to_csv(f"{OUT}/user_account.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(user_df):,} 行 → {OUT}/user_account.csv")

# ═══════════════════════════════════════════════════════
# 表2：device_fingerprint — 设备与网络表
# ═══════════════════════════════════════════════════════
print("\n[2/9] 生成 device_fingerprint 表...")
devices = []
all_device_ids = []

# 先把团伙设备加进来
for g in range(N_GANGS):
    for dev in gang_devices[g]:
        all_device_ids.append(dev)
        devices.append({
            "device_id":         dev,
            "os_type":           random.choice(["Android","iOS","VMOS","Android"]),  # VMOS=模拟器
            "os_version":        random.choice(["12.0","13.0","7.1.2","14.0"]),
            "screen_resolution": random.choice(["1080x2340","1440x3200","720x1280","2048x1536"]),
            "imei_hash":         sha(f"imei_gang{g}"),  # 团伙共用IMEI
            "mac_hash":          sha(f"mac_gang{g}"),
            "is_emulator":       random.random() < 0.4,
            "is_rooted":         random.random() < 0.3,
            "multi_user_flag":   True,
            "is_fraud_seed":     True,
        })

# 普通设备
for i in range(N_DEVICES - len(all_device_ids)):
    dev_id = f"DEV_{md5(f'normal_{i}')[:8]}"
    all_device_ids.append(dev_id)
    devices.append({
        "device_id":         dev_id,
        "os_type":           random.choice(["Android","Android","iOS","iOS","Windows"]),
        "os_version":        random.choice(["14.0","13.0","17.0","16.0","11"]),
        "screen_resolution": random.choice(["1080x2340","1170x2532","1284x2778","1080x1920"]),
        "imei_hash":         sha(f"imei_normal_{i}"),
        "mac_hash":          sha(f"mac_normal_{i}"),
        "is_emulator":       False,
        "is_rooted":         False,
        "multi_user_flag":   False,
        "is_fraud_seed":     False,
    })

device_df = pd.DataFrame(devices).drop_duplicates(subset=["device_id"])
device_df.to_csv(f"{OUT}/device_fingerprint.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(device_df):,} 行 → {OUT}/device_fingerprint.csv")

# ═══════════════════════════════════════════════════════
# 表3：ip_profile — IP画像表
# ═══════════════════════════════════════════════════════
print("\n[3/9] 生成 ip_profile 表...")
ip_records = {}

def add_ip(ip, is_fraud=False, gang_id=None):
    if ip not in ip_records:
        province = random.choice(PROVINCES)
        ip_records[ip] = {
            "ip_address":    ip,
            "ip_segment":    ".".join(ip.split(".")[:3]) + ".0/24",
            "geo_country":   "CN",
            "geo_province":  province,
            "geo_city":      random.choice(CITIES[province]),
            "isp":           random.choice(["电信","联通","移动","教育网"]),
            "is_proxy":      is_fraud and random.random() < 0.3,
            "is_datacenter": is_fraud and random.random() < 0.2,
            "ip_type":       "datacenter" if (is_fraud and random.random()<0.2) else random.choice(["home","enterprise","campus","public_wifi"]),
        }

# 团伙IP
for g in range(N_GANGS):
    for j in range(random.randint(10,20)):
        ip = rand_ip(gang_subnets[g])
        add_ip(ip, is_fraud=True, gang_id=g)

# 普通IP
for u in users[:3000]:
    add_ip(u["register_ip"])

ip_df = pd.DataFrame(list(ip_records.values()))
ip_df.to_csv(f"{OUT}/ip_profile.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(ip_df):,} 行 → {OUT}/ip_profile.csv")

# ═══════════════════════════════════════════════════════
# 表4：merchant_account — 商家表
# ═══════════════════════════════════════════════════════
print("\n[4/9] 生成 merchant_account 表...")
merchants = []
for i in range(N_MERCHANTS):
    is_colluding = (i in gang_merchants)
    reg_time = ts_rand(START - timedelta(days=365), START)
    merchants.append({
        "merchant_id":              f"MCH_{i:05d}",
        "register_time":            fmt(reg_time),
        "merchant_status":          "normal",
        "merchant_level":           random.choice(["small","mid","top"]),
        "history_violation_count":  random.randint(3,10) if is_colluding else random.randint(0,2),
        "settlement_account_hash":  sha(f"settle_{i//2}" if is_colluding else f"settle_{i}"),
        "withdraw_frequency":       random.randint(20,50) if is_colluding else random.randint(1,10),
        "category":                 random.choice(CATEGORIES),
        "platform_source":          random.choice(PLATFORMS),
        "is_fraud_seed":            is_colluding,
    })

merchant_df = pd.DataFrame(merchants)
merchant_df.to_csv(f"{OUT}/merchant_account.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(merchant_df):,} 行 → {OUT}/merchant_account.csv")

# ═══════════════════════════════════════════════════════
# 表5：order_master — 订单主表（核心）
# ═══════════════════════════════════════════════════════
print("\n[5/9] 生成 order_master 表（核心，10万条）...")
orders = []
fraud_user_ids    = [u["user_id"] for u in users if u["is_fraud_seed"]]
normal_user_ids   = [u["user_id"] for u in users if not u["is_fraud_seed"]]
fraud_merchant_ids = [f"MCH_{i:05d}" for i in gang_merchants]
normal_merchant_ids= [m["merchant_id"] for m in merchants if not m["is_fraud_seed"]]

coupon_types = ["new_user","full_reduction","platform","cashback"]

for i in range(N_ORDERS):
    r = random.random()
    if r < SKIM_RATIO:
        fraud_type = "skim"
    elif r < SKIM_RATIO + FAKE_RATIO:
        fraud_type = "fake"
    elif r < SKIM_RATIO + FAKE_RATIO + ARBI_RATIO:
        fraud_type = "arbi"
    elif r < SKIM_RATIO + FAKE_RATIO + ARBI_RATIO + REFUND_RATIO:
        fraud_type = "refund"
    else:
        fraud_type = "normal"

    if fraud_type == "skim":
        uid = random.choice(fraud_user_ids)
        mid = random.choice(fraud_merchant_ids)
        order_time = dawn_ts()
        amount = float(random.choice([99,199,299,399,499]))
        pay_amount = amount
        discount = 0.0
        coupon_id = None
        coupon_type = None
        quantity = random.randint(1,3)
        order_status = "completed"
        sku = random.choice(SKUS[:3])
        order_source = "activity"
        gang_id = users[int(uid.split("_")[1])]["gang_id"]
        reg_ip = rand_ip(gang_subnets[gang_id])
    elif fraud_type == "fake":
        uid = random.choice(normal_user_ids)
        mid = random.choice(fraud_merchant_ids)
        order_time = ts_rand()
        amount = round(random.uniform(50,500),2)
        pay_amount = amount
        discount = 0.0
        coupon_id = None
        coupon_type = None
        quantity = 1
        order_status = "completed"
        sku = random.choice(SKUS)
        order_source = random.choice(["search","recommendation"])
        reg_ip = rand_ip()
        gang_id = -1
    elif fraud_type == "arbi":
        uid = random.choice(fraud_user_ids if random.random()<0.5 else normal_user_ids)
        mid = random.choice(normal_merchant_ids)
        order_time = ts_rand()
        amount = float(random.choice([200,300,500,1000]))
        coupon_type = random.choice(["new_user","platform"])
        discount = round(amount * random.uniform(0.15,0.3), 2)
        pay_amount = amount - discount
        coupon_id = f"CPN_{md5(f'coup_{i}')[:6]}"
        quantity = 1
        order_status = random.choice(["completed","refunded"])
        sku = random.choice(SKUS)
        order_source = "activity"
        reg_ip = rand_ip()
        gang_id = -1
    elif fraud_type == "refund":
        uid = random.choice(normal_user_ids)
        mid = random.choice(normal_merchant_ids)
        order_time = ts_rand()
        amount = round(random.uniform(100,2000),2)
        pay_amount = amount
        discount = 0.0
        coupon_id = None
        coupon_type = None
        quantity = random.randint(1,5)
        order_status = "refunded"
        sku = random.choice(SKUS)
        order_source = random.choice(["search","recommendation","activity"])
        reg_ip = rand_ip()
        gang_id = -1
    else:
        uid = random.choice(normal_user_ids)
        mid = random.choice(normal_merchant_ids)
        order_time = ts_rand()
        amount = round(random.uniform(30,5000),2)
        pay_amount = amount
        discount = 0.0
        coupon_id = None
        coupon_type = None
        quantity = random.randint(1,3)
        order_status = random.choices(["completed","refunded","cancelled"],weights=[85,10,5])[0]
        sku = random.choice(SKUS)
        order_source = random.choice(["search","recommendation","activity","direct"])
        reg_ip = rand_ip()
        gang_id = -1

    pay_time = order_time + timedelta(minutes=random.randint(1,30))
    confirm_time = pay_time + timedelta(days=random.randint(1,15)) if order_status == "completed" else None

    cat_idx = SKUS.index(sku) % len(CATEGORIES)
    orders.append({
        "order_id":         f"ORD_{i:08d}",
        "user_id":          uid,
        "merchant_id":      mid,
        "sku_id":           sku,
        "spu_id":           sku.split("_")[1] if "_" in sku else sku,
        "category_id":      CATEGORIES[cat_idx],
        "order_amount":     amount,
        "pay_amount":       pay_amount,
        "discount_amount":  discount,
        "coupon_id":        coupon_id,
        "coupon_type":      coupon_type,
        "order_status":     order_status,
        "order_time":       fmt(order_time),
        "pay_time":         fmt(pay_time),
        "confirm_time":     fmt(confirm_time) if confirm_time else "",
        "order_source":     order_source,
        "quantity":         quantity,
        "unit_price":       round(amount/quantity, 2),
        "platform_source":  random.choice(PLATFORMS),
        "ip_address":       reg_ip,
        "device_id":        random.choice(gang_devices[gang_id]) if gang_id >= 0 else random.choice(all_device_ids[-N_DEVICES+len(devices)//2:] or [random.choice(all_device_ids)]),
        "fraud_type":       fraud_type,  # 仅验证用
    })

order_df = pd.DataFrame(orders)
order_df.to_csv(f"{OUT}/order_master.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(order_df):,} 行 → {OUT}/order_master.csv")

# ═══════════════════════════════════════════════════════
# 表6：payment_record — 支付记录表
# ═══════════════════════════════════════════════════════
print("\n[6/9] 生成 payment_record 表...")
payments = []
for o in orders:
    if o["order_status"] == "cancelled":
        continue
    pay_time = datetime.strptime(o["pay_time"], "%Y-%m-%d %H:%M:%S")
    is_fraud = o["fraud_type"] in ["skim","arbi"]
    payments.append({
        "payment_id":            f"PAY_{md5(o['order_id'])[:10]}",
        "order_id":              o["order_id"],
        "user_id":               o["user_id"],
        "payment_tool":          random.choice(["alipay","wechat"]) if is_fraud else random.choice(PAY_TOOLS),
        "payment_account_hash":  sha(f"pay_fraud_{o['user_id']}") if is_fraud else sha(f"pay_{o['user_id']}_{random.randint(1,3)}"),
        "payment_time":          fmt(pay_time),
        "payment_status":        "success" if o["order_status"] != "cancelled" else "failed",
        "card_bin":              f"{random.randint(400000,499999)}" if random.random()<0.2 else "",
        "installment_flag":      random.random() < 0.05,
        "amount":                o["pay_amount"],
    })

payment_df = pd.DataFrame(payments)
payment_df.to_csv(f"{OUT}/payment_record.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(payment_df):,} 行 → {OUT}/payment_record.csv")

# ═══════════════════════════════════════════════════════
# 表7：logistics_order — 物流表（FAKE-002重点）
# ═══════════════════════════════════════════════════════
print("\n[7/9] 生成 logistics_order 表...")
logistics = []
completed_orders = [o for o in orders if o["order_status"] == "completed"]

for o in completed_orders:
    is_fake = (o["fraud_type"] == "fake")
    order_time = datetime.strptime(o["order_time"], "%Y-%m-%d %H:%M:%S")

    if is_fake:
        # 空包特征：发货极快，签收极快，物流费用异常低
        ship_time = order_time + timedelta(hours=random.randint(1,3))
        receive_time = ship_time + timedelta(hours=random.randint(4,12))  # 几小时就签收
        logistics_cost = round(random.uniform(0.1, 2.0), 2)  # 异常低费用
        carrier = random.choice(["YUNDA","BEST"])  # 常见空包快递
        receive_type = random.choice(["proxy","locker"])
        sender_province = random.choice(PROVINCES)
        receiver_province = random.choice(PROVINCES)
    else:
        ship_time = order_time + timedelta(hours=random.randint(12,48))
        receive_time = ship_time + timedelta(days=random.randint(1,7))
        logistics_cost = round(random.uniform(8, 25), 2)
        carrier = random.choice(CARRIERS)
        receive_type = random.choice(["self","proxy","locker"])
        sender_province = random.choice(PROVINCES)
        receiver_province = random.choice(PROVINCES)

    logistics.append({
        "logistics_id":     f"LOG_{md5(o['order_id'])[:10]}",
        "order_id":         o["order_id"],
        "carrier_code":     carrier,
        "carrier_name":     {"SF":"顺丰","YTO":"圆通","ZTO":"中通","YUNDA":"韵达","JD_LOGISTICS":"京东物流","BEST":"百世快递"}[carrier],
        "ship_time":        fmt(ship_time),
        "receive_time":     fmt(receive_time),
        "receive_type":     receive_type,
        "sender_province":  sender_province,
        "receiver_province":receiver_province,
        "logistics_cost":   logistics_cost,
        "time_hours":       round((receive_time - ship_time).total_seconds() / 3600, 1),
        "is_fake_seed":     is_fake,
    })

logistics_df = pd.DataFrame(logistics)
logistics_df.to_csv(f"{OUT}/logistics_order.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(logistics_df):,} 行 → {OUT}/logistics_order.csv")

# ═══════════════════════════════════════════════════════
# 表8：refund_order — 退款/售后表（ARBI-003重点）
# ═══════════════════════════════════════════════════════
print("\n[8/9] 生成 refund_order 表...")
refunds = []
refund_orders = [o for o in orders if o["order_status"] == "refunded"]

for o in refund_orders:
    is_arbi = (o["fraud_type"] == "arbi")
    order_time = datetime.strptime(o["order_time"], "%Y-%m-%d %H:%M:%S")
    apply_time = order_time + timedelta(hours=random.randint(1,24) if is_arbi else random.randint(1,168))
    approve_time = apply_time + timedelta(hours=random.randint(1,4))
    complete_time = approve_time + timedelta(hours=random.randint(1,24))

    refunds.append({
        "refund_id":         f"REF_{md5(o['order_id'])[:10]}",
        "order_id":          o["order_id"],
        "user_id":           o["user_id"],
        "refund_amount":     o["pay_amount"],
        "refund_reason":     "不想要了" if is_arbi else random.choice(["质量问题","拍错了","不想要了","描述不符"]),
        "refund_reason_code":random.choice(["CHANGE_MIND","QUALITY"]),
        "apply_time":        fmt(apply_time),
        "approve_time":      fmt(approve_time),
        "complete_time":     fmt(complete_time),
        "refund_status":     "completed",
        "refund_path":       "balance" if is_arbi else random.choice(["original","balance","bank_card"]),
        "coupon_subsidy":    o["discount_amount"],
        "subsidy_recalled":  False if is_arbi else random.random() < 0.1,
        "is_arbi_seed":      is_arbi,
    })

refund_df = pd.DataFrame(refunds)
refund_df.to_csv(f"{OUT}/refund_order.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(refund_df):,} 行 → {OUT}/refund_order.csv")

# ═══════════════════════════════════════════════════════
# 表9：comment_master — 评论表（SKIM-001 + FAKE-002）
# ═══════════════════════════════════════════════════════
print("\n[9/9] 生成 comment_master 表...")
comments = []
COMMENT_TEMPLATES_FRAUD = [
    "质量很好，非常满意！","东西不错，值得购买！","好评！好评！","收到了，东西很好","完美，下次还来"
]
COMMENT_TEMPLATES_NORMAL = [
    "物流很快，包装完好","质量超出预期，非常满意","颜色和图片有点差别但还好","性价比高，推荐购买",
    "用了一段时间感觉挺好的","有点小瑕疵但整体ok","客服态度好，问题解决了"
]

commented_orders = [o for o in completed_orders if random.random() < 0.6]
for o in commented_orders:
    is_fraud = o["fraud_type"] in ["skim","fake"]
    comment_time = datetime.strptime(o["order_time"], "%Y-%m-%d %H:%M:%S") + timedelta(hours=random.randint(1,6) if is_fraud else random.randint(24,240))
    text = random.choice(COMMENT_TEMPLATES_FRAUD if is_fraud else COMMENT_TEMPLATES_NORMAL)

    comments.append({
        "comment_id":       f"CMT_{md5(o['order_id'])[:10]}",
        "order_id":         o["order_id"],
        "user_id":          o["user_id"],
        "sku_id":           o["sku_id"],
        "merchant_id":      o["merchant_id"],
        "rating":           5 if is_fraud else random.choices([1,2,3,4,5], weights=[2,3,10,25,60])[0],
        "comment_time":     fmt(comment_time),
        "has_image":        True if is_fraud and random.random()<0.7 else random.random()<0.3,
        "has_video":        False,
        "comment_text":     text,
        "text_length":      len(text),
        "sentiment_score":  round(random.uniform(0.85,1.0) if is_fraud else random.uniform(0.3,0.9), 4),
        "image_hash":       sha("fraud_img_template_01") if is_fraud else sha(f"real_img_{o['order_id']}"),
        "is_fraud_seed":    is_fraud,
    })

comment_df = pd.DataFrame(comments)
comment_df.to_csv(f"{OUT}/comment_master.csv", index=False, encoding="utf-8-sig")
print(f"   ✓ {len(comment_df):,} 行 → {OUT}/comment_master.csv")

# ═══════════════════════════════════════════════════════
# 完成汇报
# ═══════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("✅ 全部9张表生成完成！")
print("=" * 60)
summary_data = [
    ("user_account",       len(user_df),     "用户账号与画像"),
    ("device_fingerprint", len(device_df),   "设备指纹与网络"),
    ("ip_profile",         len(ip_df),       "IP画像"),
    ("merchant_account",   len(merchant_df), "商家账号"),
    ("order_master",       len(order_df),    "订单主表（核心）"),
    ("payment_record",     len(payment_df),  "支付记录"),
    ("logistics_order",    len(logistics_df),"物流数据"),
    ("refund_order",       len(refund_df),   "退款售后"),
    ("comment_master",     len(comment_df),  "评论数据"),
]
for name, cnt, desc in summary_data:
    print(f"  {name:25s}: {cnt:7,} 条  ({desc})")

print(f"\n  输出目录：{os.path.abspath(OUT)}/")
print(f"\n  ➡️  下一步：运行 script2_ingest_v2.py 处理这9张表")