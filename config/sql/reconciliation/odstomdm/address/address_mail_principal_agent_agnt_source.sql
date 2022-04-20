select count(*) as source_count, 0 as exception_count, 'NA' as comments 
from principal.agnt
where (paddr1 is not null or 
paddr2 is not null or
paddr3 is not null or
pState is not null or
(ppcode is not null and ppcode <> 0))
and fd_flag = 'Y'
and op <> 'D';