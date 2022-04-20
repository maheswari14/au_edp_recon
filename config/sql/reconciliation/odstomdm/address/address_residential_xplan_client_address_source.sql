select count (distinct a.entity_id) as source_count, 0 as exception_count, 'Xplan Residential address from client_address' as comments 
from xplan.client_address a 
join xplan.client_data b
on a.entity_id = b.entity_id 
join xplan.client_adviser c
on a.entity_id = c.client_entity_id
join xplan.adviser_data d
on d.entity_id = c.client_adviser_entity_id
where current_adv_type = 'AUFA'
and type in ('Partner Residential','Residential')
and a.op <> 'D' and b.op <> 'D' and c.op <> 'D' and d.op <> 'D'
and (street is not null or suburb is not null or state is not null or postcode is not null or country is not null);