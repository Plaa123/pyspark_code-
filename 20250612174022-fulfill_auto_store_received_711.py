# task name: MPJ - Pre Order Daily Report

from pyspark.sql.session import SparkSession
import base64
from Crypto.Cipher import AES
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
from datetime import datetime, date, timedelta

# ask kelin to get the decrypt key value
value = "91127fb46066a3f1"
while len(value) % 16 != 0:
    value += '\0'
key = str.encode(value)

unpad = lambda s: s[0:-ord(s[-1])]

start = (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")
end = (datetime.now() - timedelta(days=6)).strftime("%Y%m%d")

def decrypt(text):
    try:
        # 初始化加密器
        aes = AES.new(key, AES.MODE_ECB)
        # 优先逆向解密base64成bytes
        base64_decrypted = base64.decodebytes(text.encode(encoding='utf-8'))
        decrypted_text = unpad(aes.decrypt(base64_decrypted).decode('utf-8'))
        decrypted_code = decrypted_text.rstrip('\0')
        decrypted_code = decrypted_code.strip().replace("\n", "").replace(",", " ")
        return decrypted_code

    except:
        return ""


# Converting function to UDF
# decryptUDF = udf(lambda z: decrypt(z), StringType())

spark = SparkSession.builder \
    .appName("711 daily reports") \
    .enableHiveSupport() \
    .getOrCreate()
spark.udf.register("decryptUDF", decrypt, StringType())


spark.sql("""
INSERT OVERWRITE TABLE ads_bussiness_data.ads_fulfill_auto_store_received_report_hk
select
    cast(a.parent_id as string) as `parent_order`,
    cast(a.id as string) as `child_order`,
    'Order placed/ 等待配送' as `order_status`,
    a.order_create_time as `order_creation_time`,
    concat_ws(' - ',date_format(a.ship_start_time, 'dd/MM/yyyy'),date_format(a.ship_end_time, 'dd/MM/yyyy')) as `expected_pickup_period`,
    a.matnr as `item_code`,
    a.ware_name as `item_desc`,
    b.district as `district`,		
    a.pick_up_store_code as `store_code`,
    b.store_name as `store_name`,
    d.item_num as `qty`,
    d.receive_num as `fulfilled_qty`,
    (a.phone) as `customer_contact`,
    round(d.item_num * a.ware_price, 2) as `net_sales_amount`
from (
    select
        t1.id,
        t1.parent_id ,
        coalesce(get_json_object(order_tag, '$.selfPickupExternalStoreCode'), external_store_code ) as pick_up_store_code,
        t1.order_create_time,
        t1.ship_start_time,
        t1.ship_end_time,
        t2.matnr,
        t2.ware_name,
        t2.ware_num,
        round(t2.ware_price / 100, 2) as ware_price,
        t3.phone
    from dmall_order.wm_order  as t1
    left join dmall_order.wm_order_ware as t2 on t1.id = t2.order_id 
        and t2.dt between date_format(date_add(current_date, -8), 'yyyyMMdd') and date_format(current_date, 'yyyyMMdd')
        and t2.yn = 1
    left join (
        select
            order_id,
            decryptUDF(phone) as phone
        from dmall_order.wm_order_consignee 
        where dt between date_format(date_add(current_date, -8), 'yyyyMMdd') and date_format(current_date, 'yyyyMMdd')
    ) as t3 on t1.id = t3.order_id
    where t1.dt between date_format(date_add(current_date, -7), 'yyyyMMdd') and date_format(current_date, 'yyyyMMdd')
        and t1.order_create_time between date_format(date_add(current_date, -7), 'yyyy-MM-dd 00:00:00') and date_format(date_sub(current_date, 1), 'yyyy-MM-dd 23:59:59')
        and t1.order_status = 16 
        and t1.trade_type = 1 -- and t1.id = 10192471937015
        and t1.yn = 1 and vender_id = 11
        and t1.sale_type = 50
        and get_json_object(order_tag, '$.orderBusinessType') in (1,3,4)
) as a 
left join digital_dim.dim_store_org_info as b on a.pick_up_store_code  = b.store_code
left join (
    select 
        distinct 
        ext_locale_code, 
        vender_sku_code
    from rta_rdp_sms.compensation_detail
    where vender_id = 11 
) as c on a.matnr = c.vender_sku_code and a.pick_up_store_code = c.ext_locale_code
join (
    select 
        item_num,
        receive_num,
        order_id,
        item_code
    from dmall_waybill.store_receive_num_overdue
    where dt between date_format(date_add(current_date, -8), 'yyyyMMdd') and date_format(current_date, 'yyyyMMdd')
        and created between date_format(date_add(current_date, -7), 'yyyy-MM-dd 00:00:00') and date_format(date_sub(current_date, 1), 'yyyy-MM-dd 23:59:59')
) as d on a.id = d.order_id and a.matnr = d.item_code
where b.store_code is not null
""".format(start, end))


# results.coalesce(8).write.mode("overwrite").saveAsTable("ads_bussiness_data.ads_fulfill_auto_store_received_report_hk")

