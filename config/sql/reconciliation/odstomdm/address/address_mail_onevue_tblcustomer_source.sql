select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from onevue.tblcustomer
where ((AddrLine1  is not null and length(regexp_replace(AddrLine1,' ','','g'))> 0) or
AddrLine2  is not null or 
Addrline3 is not null or 
Addrline4  is not null or 
Suburb  is not null or 
State  is not null or 
Postcode  is not null or 
(CountryCode is not null and length(regexp_replace(Countrycode,' ','','g'))> 0))
and op <> 'D';