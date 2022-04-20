select count (distinct a.entity_id)  as source_count, 0 as exception_count, 'Xplan Residential address from adviser_address' as comments 
from xplan.adviser_address a
join xplan.adviser_data b
on a.entity_id = b.entity_id 
where type in ('Partner Residential','Residential')
and current_adv_type = 'AUFA'
and b.op <> 'D' and a.op <> 'D'
and (street is not null or suburb is not null or state is not null or postcode is not null or country is not null);