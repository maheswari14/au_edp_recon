with owner as (
select cast(persons.id as text), policy.policy_no,  owned.op, 'Primary Owner' as role
from sam.persons persons 
left join sam.owned owned on  persons.id=owned.id  
right join sam.policy policy on policy.policy_no=owned.owned 
where owned.id is not null and owned.owned is not null and policy.valid_flag!='B')

,dependant as (
select cast(persons.id as text), policy.policy_no,   covered.op, 
case when onr.id is null then 'Dependant' 
     when onr.id is not null then 'Remove' end as role
from sam.persons persons 
left join sam.covered covered on  persons.id=covered.id 
right join sam.policy policy on policy.policy_no=covered.covd  
left join owner onr on cast(persons.id as text)=cast(onr.id as text) and cast(policy.policy_no as text)=cast(onr.policy_no as text) 
where covered.id is not null and covered.covd is not null and policy.valid_flag!='B')

,a as (
select * from owner 
union all
select * from dependant where role !='Remove')

select count(*) as source_count, 0 as exception_count, 'Active Records Only' as comments
from a where op <> 'D'