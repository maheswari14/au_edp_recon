With a as 
(select master_id, rank() over (partition by master_id order by change_date desc) as rnk
from mdm.master_role_product_policy_history)

select count(*) as target_count
from a
where rnk = 1