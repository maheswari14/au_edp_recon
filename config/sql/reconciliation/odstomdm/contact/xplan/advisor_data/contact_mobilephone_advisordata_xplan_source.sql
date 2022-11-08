With cc as
(
select d.entity_id,type,value,index,d.op,row_number() over (partition by d.entity_id,type order by preferred desc,exp_email nulls first,value nulls last,index desc) as rn
from xplan.adviser_contact ac
join xplan.adviser_data d
on d.entity_id = ac.entity_id
where current_adv_type = 'AUFA'
and type in ('Home Email','Home Fax','Home Phone','Mobile Phone','Other Email','Other Fax',
'Other Phone','Work Email','Work Fax','Work Phone')
and d.op <> 'D' 
and value is not null
)

select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from cc
where type = 'Mobile Phone' and rn = 1