select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from garradin.namadrmail  
where ((address1  is not null and length(regexp_replace(address1,' ','','g'))> 0) or
address2  is not null or 
address3 is not null or 
address4  is not null or 
suburb  is not null or 
state  is not null or 
postcode  is not null or 
--(country is not null and length(regexp_replace(country,' ','','g'))> 0)
)
and op <> 'D'