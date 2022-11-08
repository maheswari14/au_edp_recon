select count(*) as source_count, 0 as exception_count, 'The target query has excluded some records with null/blank addresses as the fix for this was not in place during initial deployment on 12/11/2020.' as comments
from principal.pepl
where ((use_postal_flag = 'N' and (addr1  is not null or addr2  is not null or addr3  is not null or state  is not null or (pcode is not null and pcode <> 0)))
 or (use_postal_flag = 'Y' and (paddr1 is not null or paddr2 is not null or paddr3 is not null or pstate is not null or (ppcode is not null and ppcode <> 0))))
and op <> 'D'