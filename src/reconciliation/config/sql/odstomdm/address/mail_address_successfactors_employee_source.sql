SELECT count(*) as source_count, 0 as exception_count, 'NA' as comments 
from ec.employee 
where (postal_address_Line_1 is not null 
or postal_address_Line_2 is not NULL
or postal_address_Line_2 is not NULL
or postal_suburb is not NULL
or postal_state is not NULL
or postal_postcode is not null)
and op <> 'D';