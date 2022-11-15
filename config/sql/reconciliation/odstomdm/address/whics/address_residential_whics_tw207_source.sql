With all_add as (
select *, row_number() over (partition by customer, addr_type order by dte_on desc) as rn
from whics.tw207 )
,latest_addr as (select *  from all_add  where rn = 1)
select count(*) as source_count, 0 as exception_count, 'There are some known issues' as comments 
from latest_addr a
join whics.tw202 b  on b.addr_cust = a.customer
where a.addr_type = 'R' and a.op <> 'D'

