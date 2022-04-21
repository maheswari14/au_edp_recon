select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from onevue.tblamlcustomer 
where (amladdrblock1line1 is not null or 
amladdrblock1line2  is not null or 
amladdrblock1line3 is not null or 
amladdrblock1Suburb  is not null or 
amladdrblock1State  is not null or 
amladdrblock1Postcode  is not null or 
amladdrblock1CountryCode is not null)
and op <> 'D'