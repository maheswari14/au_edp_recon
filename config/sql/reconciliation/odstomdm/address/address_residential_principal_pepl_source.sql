select count(*) as source_count, 0 as exception_count, 'The target query has excluded some records with null/blank addresses as the fix for this was not in place during initial deployment on 12/11/2020.' as comments
from principal.pepl
where (addr1  is not null or 
addr2  is not null or 
addr3  is not null or 
State  is not null or 
(pcode  is not null and pcode <> 0)) 
and op <> 'D'
