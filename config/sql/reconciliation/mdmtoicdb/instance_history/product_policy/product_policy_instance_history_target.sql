With a as
(Select new_master_id, rank() over (partition by new_master_id order by change_date desc) as rnk
from mdm.instance_product_policy_history)

select count(*) as target_count
from a
where rnk = 1