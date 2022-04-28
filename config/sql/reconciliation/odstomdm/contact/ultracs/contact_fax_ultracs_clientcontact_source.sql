select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.clientcontact clnt
where trim(both(clnt.FaxNumber )) <> ''
and lower(trim(clnt.FaxNumber)) is not null
and clnt.op !='D'
