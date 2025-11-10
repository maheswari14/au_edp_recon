select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from garradin.clients clts
join 
garradin.namadr nmdr on 
clts.client =nmdr.na_id
where trim(both(nmdr.na_business_phone)) <> '' 
and lower(trim(nmdr.na_business_phone)) is not null
and nmdr.op <> 'D'
and nmdr.na_cat = 'CLNT'
