with a as (select ((select count(*) 
from xplan.client_data c 
join xplan.client_adviser a
on c.entity_id = a.client_entity_id
join xplan.adviser_data d
on d.entity_id = a.client_adviser_entity_id
where current_adv_type = 'AUFA'
and c.op <> 'D')
+
(select count(*) 
from xplan.adviser_data where current_adv_type = 'AUFA')) as source_count)

select source_count, 0 as exception_count, 'NA' as comments
from a;
