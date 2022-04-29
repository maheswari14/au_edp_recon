select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ultracs.clientcontact clnt
where (length(regexp_replace(PhoneBusiness,'[^0-9]+','','g'))=10 and 
   substring((regexp_replace(PhoneBusiness,'[^0-9]+','','g')),1,2) not in ('04','05') )
and trim(both(clnt.phonePrivate)) <> ''
and lower(trim(clnt.phonePrivate)) is not null
and op <> 'D'