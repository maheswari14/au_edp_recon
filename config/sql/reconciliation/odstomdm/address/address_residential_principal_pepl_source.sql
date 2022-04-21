select count(*) as source_count, 0 as exception_count, 'NA' as comments
from principal.pepl
where (addr1  is not null or 
addr2  is not null or 
addr3  is not null or 
State  is not null or 
(pcode  is not null and pcode <> 0)) 
and op <> 'D'
and id not in ('2204708', '2218082', '2225918', '2685267')