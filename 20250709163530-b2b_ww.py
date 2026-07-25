# task name: MPJ - Pre Order Daily Report

from pyspark.sql.session import SparkSession
import base64
from Crypto.Cipher import AES
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
from datetime import datetime, date, timedelta

# ask kelin to get the decrypt key value
value = "60579c5417cbb8e5"
while len(value) % 16 != 0:
    value += '\0'
key = str.encode(value)

unpad = lambda s: s[0:-ord(s[-1])]

start = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d 00:00:00")
end = (datetime.now() - timedelta(days=0)).strftime("%Y-%m-%d 00:00:00")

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
    .appName("b2b_efc_555519") \
    .enableHiveSupport() \
    .getOrCreate()
spark.udf.register("decryptUDF", decrypt, StringType())


spark.sql("""
INSERT OVERWRITE TABLE ads_bussiness_data.b2b_ww
    select
  now() as `Send Date`,
  215962 as `Store No`,
  a.order_id as `Order No`,
  min(a.`matnr`) as `Item Code`,
  min(a.`ware_name`) as `Product Name`,
  sum(a.ware_num) as `Qty`,
  min(b.order_time) as `Order Created Time`,
  concat(b.shipment_date, ' ',b.shipment_time) as `Expected Delivery Time`,
  decryptUDF(b.consignee_name) as `Name`,
  decryptUDF(b.consignee_phone)  as `Phone`,
  decryptUDF(b.consignee_address) as `Address`
from(
  select *
  from dmall_order_produce.`produce_order_ware`
  where store_id = 555519
) a
  join (
  select *
  from dmall_order_produce.produce_order
  where store_id = 555519
    and `order_time` >= '{}'
    and `order_time` < '{}'
   and order_status != 128
  )as b
  on a.order_id = b.order_id
group by
  a.order_id,
  a.sku_id,
  b.shipment_date,
  b.shipment_time,
  decryptUDF(b.consignee_address),
  decryptUDF(b.consignee_name),
  decryptUDF(b.consignee_phone)
order by
  `Order No`,
  `Item Code`,
  `Expected Delivery Time`
""".format(start, end))

