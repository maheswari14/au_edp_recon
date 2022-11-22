With total_count as
(select (select count(*) 
from xplan.client_data a
join xplan.client_adviser c on c.client_entity_id = a.entity_id
join xplan.adviser_data d on d.entity_id = c.client_adviser_entity_id
where current_adv_type = 'AUFA' and a.Is_Partner <> 'Yes' and a.op <> 'D')
+
(select count(*) 
from xplan.client_data a
join xplan.client_adviser c on c.client_entity_id = a.entity_id
join xplan.adviser_data d on d.entity_id = c.client_adviser_entity_id
where current_adv_type = 'AUFA' and a.Is_Partner <> 'Yes' and a.op <> 'D')
+
(select count(*)  
from xplan.client_data a
join xplan.client_adviser c on c.client_entity_id = a.entity_id
join xplan.adviser_data d on d.entity_id = c.client_adviser_entity_id
where current_adv_type = 'AUFA' and a.Is_Partner = 'Yes' and a.op <> 'D') as source_count)

select *, 0 as exception_count, 'Active records only - known issue with current_Adv_type -reference - PG15156' as comments
from  total_count