select count(*) as source_count, 0 as exception_count, 'source table: client_data - known issue with current_Adv_type -reference - PG15156' as comments
from xplan.client_data c 
join xplan.client_adviser a
on c.entity_id = a.client_entity_id
join xplan.adviser_data d
on d.entity_id = a.client_adviser_entity_id
where current_adv_type = 'AUFA'
and c.op <> 'D'
