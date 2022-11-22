select count(*) as source_count, 0 as exception_count, 'Active records only -  known issue with current_Adv_type -reference - PG15156' as comments
from xplan.client_data a
join xplan.client_adviser c
on c.client_entity_id = a.entity_id
join xplan.adviser_data d
on d.entity_id = c.client_adviser_entity_id
where d.current_adv_type = 'AUFA'
and a.Is_Partner <> 'Yes'
and a.op <> 'D'