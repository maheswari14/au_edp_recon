select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from onevue.tblamlcustomer 
where (AMLAddrBlock1Line1 is not null or 
AMLAddrBlock1Line2  is not null or 
AMLAddrBlock1Line3 is not null or 
amladdrblock1Suburb  is not null or 
amladdrblock1State  is not null or 
amladdrblock1Postcode  is not null or 
amladdrblock1CountryCode is not null)
and op <> 'D';