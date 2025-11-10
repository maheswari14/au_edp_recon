select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from garradin.clients clts
join 
garradin.namadr nmdr on 
clts.client =nmdr.na_id
where trim(both(nmdr.mobilephone)) <> '' 
and lower(trim(nmdr.mobilephone)) is not null
and nmdr.op <> 'D'
and nmdr.na_cat = 'CLNT'
