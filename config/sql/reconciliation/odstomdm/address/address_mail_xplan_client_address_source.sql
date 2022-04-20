select  count (distinct a.entity_id) as source_count, 0 as exception_count, 'Xplan Mail address from client_address' as comments 
from xplan.client_address a 
join xplan.client_data b
on a.entity_id = b.entity_id 
join xplan.client_adviser c
on a.entity_id = c.client_entity_id
join xplan.adviser_data d
on d.entity_id = c.client_adviser_entity_id
where current_adv_type = 'AUFA'
and type in ('Partner Postal','Postal')
and a.op <> 'D' and b.op <> 'D' and c.op <> 'D' and d.op <> 'D'
and (street is not null or suburb is not null or state is not null or postcode is not null or country is not null)
and a.entity_id not in (select distinct entity_id from XPLAN.client_address where preferred = 'Yes' and op <> 'D' and
(street is null and suburb is null and state is null and postcode is null and country is null));