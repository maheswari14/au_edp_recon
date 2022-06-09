With a as 
(select source_system_id, source_system, rank() over (partition by source_system_id, source_system order by change_date desc) as rnk
from mdm.instance_role_service_history)

select count(*) as target_count 
from a
where rnk = 1