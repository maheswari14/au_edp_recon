with blaclistcust as (
select customer_blacklist_key, 
cast(btrim(split_part(customer_blacklist_key,'|',2)) as text) as client, 
cast(btrim(split_part(customer_blacklist_key,'|',3)) as text) as customer,
cast(btrim(split_part(customer_blacklist_key,'|',4)) as text) as hpolicy
from referencedata.all_customer_blacklist)

select count(*) as target_count
from mdm.c_product_policy_i
where eng_source_system = 'WHICS'
and src_pp_number not in (select hpolicy from  blaclistcust)