With a as 
(Select master_id,new_mdm_active,new_source_system,new_source_table,new_group_size,
new_pp_type,new_pp_number,new_pp_start_date,new_pp_end_date,new_pp_status,new_pp_financial_flag,new_product_code,new_paid_to_date,new_c_payment_method,new_latest_product_flag,
new_member_product_category_code,new_member_product_category_desc,new_product_desc,new_c_policy_status,rank() over (partition by master_id order by change_date desc) as rnk
from icdb_mdm.instance_product_policy_history)

select  count(*) as target_count
from  a
where rnk = 1
