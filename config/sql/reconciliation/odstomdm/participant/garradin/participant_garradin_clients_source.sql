select  count(*) as source_count, 0 as exception_count, 'NA' as comments 
from garradin.clients a
join garradin.namadr b on 
a.client =b.na_id
and b.na_cat = 'CLNT'