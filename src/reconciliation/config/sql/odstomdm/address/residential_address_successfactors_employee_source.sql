select count(*) as source_count, 0 as exception_count, 'NA' as comments 
from ec.employee 
where (address_Line_1 is not null 
or address_Line_2 is not NULL
or address_Line_2 is not NULL
or suburb is not NULL
or state is not NULL
or postcode is not null)
and op <> 'D';