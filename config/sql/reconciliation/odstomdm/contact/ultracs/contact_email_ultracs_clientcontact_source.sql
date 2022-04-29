select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.clientcontact clnt
where trim(both(clnt.EmailAddress )) <> ''
and lower(trim(clnt.EmailAddress)) is not null
and op <> 'D'
--35750,0,NA