With a as (select master_id,mdm_active,source_system,source_table,group_size,
pp_type,pp_number,pp_start_date,pp_end_date,pp_status,pp_financial_flag,product_code,paid_to_date,c_payment_method,latest_product_flag,
member_product_category_code,member_product_category_desc,product_desc,c_policy_status
from icdb_mdm.master_product_policy)
select count(*) as source_count,0 as exception_count,'NA' as comments
from  a