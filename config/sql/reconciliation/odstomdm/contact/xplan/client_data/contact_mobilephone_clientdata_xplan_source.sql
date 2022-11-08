With n as
(SELECT a.*
from XPLAN.client_contact a 
join xplan.client_data b
on a.entity_id = b.entity_id 
join xplan.client_adviser c
on a.entity_id = c.client_entity_id
join xplan.adviser_data d
on d.entity_id = c.client_adviser_entity_id
where current_adv_type = 'AUFA'
and type in ('Home Email','Home Fax','Home Phone','Mobile Phone','Other Email','Other Fax',
'Other Phone','Work Email','Work Fax','Work Phone')
and a.op <> 'D' and b.op <> 'D' and c.op <> 'D' and d.op <> 'D'
and (value is not null))
,cc as 
(select entity_id,type,value,index,row_number() over (partition by entity_id,type order by preferred desc,exp_email nulls first,value nulls last,index desc) as rn
from n)

select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from cc
where type = 'Mobile Phone' and rn = 1