select count(*) as source_count, 0 as exception_count, 'NA' as comments 
from principal.agnt
where (addr1  is not null or 
addr2  is not null or 
addr3  is not null or 
State  is not null or 
pcode  is not null )
and fd_flag = 'Y'
and op <> 'D';