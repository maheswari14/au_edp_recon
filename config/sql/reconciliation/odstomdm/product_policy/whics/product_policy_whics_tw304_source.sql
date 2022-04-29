with a as (
select hpolicy,op,dte_on,scale,
case when prod_2 is not null then concat(hpolicy,'_',to_char(dte_on, 'dd/mm/yyyy'),'_',prod_2) end as prod1,
case when prod_3 is not null then concat(hpolicy,'_',to_char(dte_on, 'dd/mm/yyyy'),'_',prod_3) end as prod2 
from whics.tw304)

,b as (
select a.hpolicy, a.prod1,a.dte_on,a.scale,op from a where a.prod1 is not null
union all (select hpolicy, prod2, dte_on, scale,op from a where prod2 is not NULL )
union all (select hpolicy, prod2, dte_on, scale,op from a where prod1 is NULL and prod2 is null))

,c as (
select  case when b.prod1 is null then concat(b.hpolicy,'_',to_char(b.dte_on, 'dd/mm/yyyy')) else b.prod1 end as tmp_product_id
from b
join  whics.tw301 tw301  on b.hpolicy=tw301.hpolicy)

select count(distinct tmp_product_id) as source_count, 0 as exception_count, 'NA' as comments
from c