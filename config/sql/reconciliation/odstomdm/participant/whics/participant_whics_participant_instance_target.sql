with a as (
select  split_part(customer_blacklist_key,'|',3) as blacklist_customer
from referencedata.all_customer_blacklist)

,b as (select  source_id from mdm.c_participant_i  where eng_source_system='WHICS'
EXCEPT 
select blacklist_customer from a)

select count(*) as target_count from b