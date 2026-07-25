from pyspark.sql.session import SparkSession
from datetime import datetime, date, timedelta


spark = SparkSession.builder \
            .appName("711 daily reports") \
            .enableHiveSupport() \
            .getOrCreate()

start = (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")
end = (datetime.now() - timedelta(days=0)).strftime("%Y%m%d")
start_time = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d 00:00:00")
end_time = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d 23:59:59")

# udf_regist = spark.sql({"""
#     ADD JAR jfs:///user/ddw_oms/udf/dmall-dw-udf-1.0.0-meta.jar;
#     CREATE TEMPORARY FUNCTION json_field_sum AS 'com.dmall.ddw.udf.UDFJsonArrayLongSum';
# """})

results = spark.sql("""
with order_table as (
     select 
          erp_store_id,
          id,
          vender_id,
          order_status,
          status_code,
          financial_status,
          payment_detail,
          parent_id,
          webuser_id,
          order_tag,
          order_create_time,
          order_origin,
          sale_type,
          shipment_date,
          shipment_type,
          order_pay_time,
          order_price,
          properties,
          freight_fee,
          enjoy_card_promotion_detail
     from dmall_order.wm_order
     where order_type=1
          and dt >= '20250410' and dt <= '20250423'
          and id = 33148932061
          and ((sale_type = 50 and parent_id is not null) or (sale_type != 50 and parent_id is NULL))
          and vender_id in (5,11,12,58964) and sale_type in (1,48,49,50,52)
),
order_ware_table as (
     select
         a.*,
         b.*
     from order_table  as a 
     left join (
          select 
               order_id,
               properties as ware_properties,
               voucher_detail,
               promotion_detail,
               dmall_coupon_detail,
               matnr, 
               ware_price,
               ware_num, 
               promotion_price, 
               coupon_amount
          from dmall_order.wm_order_ware
          where dt >= '20250410' and dt <= '20250423'
          and yn = 1 and order_id = 33148932061
     ) as b on a.id = b.order_id
)

SELECT
     from_unixtime(unix_timestamp(), 'yyyy-MM-dd HH:mm:ss') as load_time,
     COALESCE(ord.order_date_period, '') as order_date_period,
     COALESCE(ord.vender_id, '') as vender_id,
     COALESCE(ord.country_territory, '') as country_territory,
     COALESCE(ord.district, '') as district,
     COALESCE(ord.store_code, '') as store_code,
     COALESCE(ord.store_name, '') as store_name,
     COALESCE(ord.order_status, '') as order_status, -- 訂單主狀態
     COALESCE(ord.posting_status, '') as posting_status, -- 過帳狀態
     COALESCE(ord.payment_method, '') as payment_method, -- 付款方式
     COALESCE(ord.pay_methed_detail, '') as pay_methed_detail, -- 付款方式明細
     COALESCE(ord.payment_trade_num, '') as payment_trade_num, -- 支付流水號
     COALESCE(ord.vender_trade_no, '') as vender_trade_no, -- 第三方交易編號
     COALESCE(k1.order_id, '') as child_order_no, -- 訂單編號
     COALESCE(ord.parent_order_no, '') as parent_order_no, -- 父單號
     COALESCE(ord.member_id, '') as member_id, -- 會員ID
     COALESCE(ord.yuu_id, '') as yuu_id, -- yuu ID
     COALESCE(ord.order_create_time, '') as order_create_time, -- 訂單日期
     COALESCE(ord.order_origin, '') as order_origin, -- 訂單來源
     COALESCE(ord.sale_type, '') as sale_type, -- 銷售類型
     COALESCE(ord.expected_shipment_pickup_date, '') as expected_shipment_pickup_date, -- 預計送貨/取貨日期
     COALESCE(ord.fulfillment_type, '') as fulfillment_type, -- 履約方式
     COALESCE(ord.order_payment_time, '') as order_payment_time, -- 訂單支付時間
     COALESCE(ord.order_pickpack_time, '') as order_pickpack_time, -- 揀貨完成時間
     COALESCE(ord.order_completion_time, '') as order_completion_time, -- 訂單完成時間
     COALESCE(k3.refund_no, '') as refund_no, -- 退款號碼
     CASE WHEN k3.refund_status in(3,5)	THEN 'Refunding'
        WHEN k3.refund_status = 6	THEN 'Refunded'
        else '' 
    end as refund_status, -- 退款狀態
     COALESCE(k3.refund_complete_time, '') as refund_time,-- 訂單退款時間
     COALESCE(k3.refunding_amount, 0.0) as refunding_amount,-- 退款中金額
     COALESCE(k3.refunded_amount, 0.0) as refunded_amount,-- 已退款金額
     COALESCE(ord.currency, '') as currency, -- 貨幣
     COALESCE(k2.cat_code, '') AS cate_id, -- Cate ID
     COALESCE(k2.cat_name, '') AS cate_name, -- Cate 名称
     COALESCE(k2.sub_cat_code, '') AS sub_cate_id, -- Sub Cate ID
     COALESCE(k2.sub_cat_name, '') AS sub_cate_name, -- Sub Cate Name
     COALESCE(k1.matnr, '') AS item_code, -- 產品編號
     COALESCE(k2.item_desc_en, '') AS item_name, -- 產品名稱
     COALESCE(k1.ware_num, 0) AS sales_qty, -- 售賣數量
     round(COALESCE(k1.ware_price,0) /100, 2) AS original_price, -- 售賣單價 (RSP)
     round(COALESCE((k1.ware_price*k1.ware_num - k1.promotion_price - k1.coupon_amount - k1.payment_disc + round(COALESCE(kp.payment_vendor, 0), 2) - k1.voucher_use_amount + k1.voucher_diff_amount),0)/100, 2) AS sales_amount, -- 售賣金額 (折後)
     COALESCE(k3.returned_num, 0) AS return_qty, -- 退貨數量
     round(COALESCE(k3.real_refund_amount, 0) / 100, 2) AS return_amount, -- 退款金額
     COALESCE(k1.ware_num, 0)-COALESCE(k3.returned_num, 0) AS net_sales_qty, -- 淨售數量
     round(COALESCE((k1.ware_price*k1.ware_num - k1.promotion_price - k1.coupon_amount - k1.payment_disc + round(COALESCE(kp.payment_vendor, 0), 2) - k1.voucher_use_amount + k1.voucher_diff_amount - COALESCE(k3.real_refund_amount, 0)), 0)/100,2 ) AS net_sales_amount, -- 售賣淨額
     concat_ws(',',k1.promo_id_0,k1.promo_id_1,k1.promo_id_2) AS promo_code, -- 促銷ID
     round(COALESCE(k1.promotion_price, 2) / 100, 1) AS promo_disc, -- 促銷金額
     COALESCE(k1.coupon_apply_id, '') as coupon_apply_id, -- 優惠券批次id
     round(COALESCE(k1.coupon_amount, 2)/100, 2) AS coupon_disc, -- 優惠券金額
     COALESCE(k1.payment_disc_id, '') AS payment_disc_id, -- 支付優惠ID
     COALESCE(k1.payment_promo_code, '') AS payment_promo_code, -- 支付優惠代碼
     round(COALESCE(kp.payment_banner, 0) / 100, 2) AS payment_disc_borne_by_banner, -- 支付優惠金額 (Banner)
     round(COALESCE(kp.payment_vendor, 0) / 100, 2) AS payment_disc_borne_by_vendor, -- 支付優惠金額 (協力廠商)
     concat_ws(',',k1.voucher_id_0,k1.voucher_id_1,k1.voucher_id_2) AS voucher_id, -- 套票/印花換購Voucher ID
     round(COALESCE((k1.voucher_use_amount - k1.voucher_diff_amount), 0) / 100, 2) AS voucher_face_value -- 套票/印花換購兌換價值
FROM ads_bussiness_data.ads_online_sale_order_detail as ord
left join (
     select 
          order_id, 
          matnr, 
          ware_price,
          ware_num, 
          promotion_price, 
          coupon_amount, 
          COALESCE(get_json_object(enjoy_card_promotion_detail,'$[0].amount'),0) as payment_disc,
          COALESCE(get_json_object(ware_properties,'$.voucherAmount'),0) as voucher_use_amount,
          COALESCE(get_json_object(ware_properties,'$.voucherDiffAmount'),0) as voucher_diff_amount,
          get_json_object(promotion_detail , '$[0].vid') as promo_id_0, 
          get_json_object(promotion_detail , '$[1].vid') as promo_id_1, 
          get_json_object(promotion_detail , '$[2].vid') as promo_id_2,
          get_json_object(dmall_coupon_detail,'$[0].applyId') as coupon_id,
          get_json_object(enjoy_card_promotion_detail,'$[0].vid') as payment_disc_id,
          get_json_object(enjoy_card_promotion_detail,'$[0].couponCode') as payment_promo_code,
          get_json_object(dmall_coupon_detail, '$[0].applyId') as coupon_apply_id,
          get_json_object(voucher_detail,'$[0].voucherId') as voucher_id_0, 
          get_json_object(voucher_detail,'$[1].voucherId') as voucher_id_1, 
          get_json_object(voucher_detail,'$[2].voucherId') as voucher_id_2,
          'item' as item_type
     from order_ware_table
     -- 将各个商家的订单运费以商品的形式呈现
     UNION ALL
     select 
          id as order_id,
          case when vender_id=5 and get_json_object(properties, '$.freightFee')>0 then '026195'
                when vender_id=5 and get_json_object(properties, '$.freightFee')=0 then '312827'
                when vender_id=11 and get_json_object(properties, '$.freightFee')>=0 then '060488003'
                when vender_id=12 and get_json_object(properties, '$.freightFee')>=0 then '005046000'
                when vender_id=58964 and get_json_object(properties, '$.freightFee')>=0 then '5046000'
                else NULL 
          end as matnr,
          get_json_object(properties, '$.freightFee') as ware_price,
          1 as ware_num,
          0 as promotion_price,
          0 as coupon_amount,
          0 as payment_disc,
          0 as voucher_use_amount,
          0 as voucher_diff_amount,
          NULL as promo_id_0, NULL as promo_id_1, NULL as promo_id_2,
          NULL as coupon_id,
          NULL as payment_disc_id,
          NULL as payment_promo_code,
          '' as coupon_apply_id,
          NULL as voucher_id_0, NULL as voucher_id_1, NULL as voucher_id_2,
          'freight' as item_type
     from order_table
     where get_json_object(properties, '$.freightFee')>=0
  -- 将各个商家的订单包装费以商品的形式呈现
     UNION ALL
     select 
          id as order_id,
          case when vender_id=5 and get_json_object(properties, '$.packageAmount')>=0 then '163311'
          when vender_id=11 and get_json_object(properties, '$.packageAmount')>=0 then '060488004'
          when vender_id=12 and get_json_object(properties, '$.packageAmount')>=0 then '580647'
          else NULL end
          as matnr,
          get_json_object(properties, '$.packageAmount') as ware_price,
          1 as ware_num,
          0 as promotion_price,
          0 as coupon_amount,
          0 as payment_disc,
          0 as voucher_use_amount,
          0 as voucher_diff_amount,
          NULL as promo_id_0, NULL as promo_id_1, NULL as promo_id_2,
          NULL as coupon_id,
          NULL as payment_disc_id,
          NULL as payment_promo_code,
          '' as coupon_apply_id,
          NULL as voucher_id_0, NULL as voucher_id_1, NULL as voucher_id_2,
          'freight' as item_type
     from order_table
     where get_json_object(properties, '$.packageAmount')>=0
     -- 将各个商家的订单自提处理费以商品的形式呈现
     UNION ALL
     select 
          id as order_id,
          case when vender_id=5 and get_json_object(properties, '$.handlingFee')>=0 then '293332'
          else NULL end
          as matnr,
          get_json_object(properties, '$.handlingFee') as ware_price,
          1 as ware_num,
          0 as promotion_price,
          0 as coupon_amount,
          0 as payment_disc,
          0 as voucher_use_amount,
          0 as voucher_diff_amount,
          NULL as promo_id_0, 
          NULL as promo_id_1, 
          NULL as promo_id_2,
          NULL as coupon_id,
          NULL as payment_disc_id,
          NULL as payment_promo_code,
          '' as coupon_apply_id,
          NULL as voucher_id_0, 
          NULL as voucher_id_1, 
          NULL as voucher_id_2,
          'freight' as item_type
     from order_table
     where get_json_object(properties, '$.handlingFee')>=0
) k1 on k1.order_id = ord.child_order_no
-- Get the item category, sub-category and item desc as below
LEFT JOIN (
     select
          w1.vender_id as vender_id,
          w1.rf_id as matnr,
          w4.item_desc_en as item_desc_en,
          w4.item_desc_cn as item_desc_cn,
          w1.matkl as sub_cat_code,
          w2.name as sub_cat_name,
          w3.code as cat_code, -- w3.code
          w3.name as cat_name -- w3.name
     from dmall_ware.ware_ware w1
     left join (
          select 
                * 
          from dmall_ware.cat_small_classify
     ) w2 on w1.matkl=w2.code and w1.vender_id=w2.vender_id
     left join (
          select 
                vender_id, 
                code, 
                name, 
                split_last_cat as sub_cat_id
          from dmall_ware.cat_framework_level
          LATERAL VIEW EXPLODE(
             SPLIT(REGEXP_REPLACE(classifylist, '#', ''), ',')  -- 先全局替换#号，再拆分
             ) exploded_table as split_last_cat
          where ((vender_id=11 and level=1) or (vender_id in (5,12,58964) and level=4))
     ) w3 on w2.id = w3.sub_cat_id and w2.vender_id=w3.vender_id
     left join (
          select 
                business_key,
                get_json_object (get_json_object (doc_map, '$.en_US'),'$.sap_title') as item_desc_en,
                get_json_object (get_json_object (doc_map, '$.zh_HK'),'$.sap_title') as item_desc_cn
          from dmall_ware.i18n_business_language
          where business_code = 'ware_ware'
     ) w4 on w1.ware_id=w4.business_key
     where w1.vender_id in (5,11,12,58964)
) k2 on k1.matnr=k2.matnr
-- Get the item category, sub-category and item desc as below
LEFT JOIN (
     SELECT
          ref.refund_no,
          ref.order_id as order_id,
          ref.refund_status,
          ref.refunding_amount,
          ref.refunded_amount,
          ref.round_off_amt,
          ref.refund_complete_time,
          gs.matnr,
          gs.real_refund_amount,
          gs.returned_num
     FROM (
     SELECT
          a.id as refund_no,
          a.order_id as order_id,
          a.refund_status as refund_status,
          a.as_applyment_id ,
          case when a.refund_status in (3,5) then a.refund_amount else 0 end AS  refunding_amount,
          case when a.refund_status = 6 then a.refund_amount else 0 end AS  refunded_amount,
          abs(b.refund_amount) as round_off_amt,
          a.update_time as refund_complete_time
     FROM dmall_refund.refund_bills a
     left join (
          select
               bills_id,
               refund_amount
          from dmall_refund.refund_entry
          where refund_type = 10013
     ) b on a.id = b.bills_id
     WHERE a.dt >= '20240423' and a.dt <= '20250423'
          and a.refund_status in (3, 5, 6)
          and order_id > 0 and order_id is not NULL
     ) as ref
     left join (
     select 
          order_id, 
          matnr,
          apply_id ,
          returned_num, 
          real_refund_amount
     from dmall_refund.as_applyment_goods
     ) as gs on gs.order_id = ref.order_id and gs.apply_id = ref.as_applyment_id 
) k3 on k1.matnr=k3.matnr and k1.order_id=k3.order_id
left join (
     select 
          order_id, 
          matnr,
          sum(if(payerType = 2 , amount * payerPercent / 100, 0)) as payment_banner,
          sum(if(payerType = 3 , amount * payerPercent / 100, 0)) as payment_vendor
     from (
          select 
               order_id, 
               matnr,
               get_json_object(enjoy_card_promotion_detail, '$[0].expDetail[0].payerType') as payerType,
               get_json_object(enjoy_card_promotion_detail, '$[0].expDetail[0].payerPercent') as payerPercent,
               get_json_object(enjoy_card_promotion_detail, '$[0].amount')  as amount
          FROM order_ware_table
          where enjoy_card_promotion_detail <> '[]' and enjoy_card_promotion_detail is not null
     ) as a 
     group by order_id,matnr
) as kp on k1.order_id = kp.order_id and k1.matnr = kp.matnr
left join (
    select 
          child_order_no,
          min(refund_time) as refund_time,
          min(refund_no) as refund_no,
          min(refund_status) as refund_status,
          min(refund_time) as refund_time,
          min(refunding_amount) as refunding_amount,
          min(refunded_amount) as refunded_amount
    from ads_bussiness_data.ads_online_sale_order_detail
    where order_type = 'refund_order'
    group by child_order_no
) as ref on ord.child_order_no = ref.child_order_no
where k1.matnr is not null and (k1.item_type = 'item' or (k1.item_type='freight' and k1.ware_price > 0))
and ord.order_type = 'sale_order'
""".format(start, end, start_time, end_time))


results.coalesce(8).write.mode("overwrite").saveAsTable("ads_bussiness_data.ads_online_sale_item_detail_rt")