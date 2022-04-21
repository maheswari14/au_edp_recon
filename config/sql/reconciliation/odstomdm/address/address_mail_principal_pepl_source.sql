select count(*) as source_count, 0 as exception_count, 'NA' as comments
from principal.pepl
where ((use_postal_flag = 'N' and (addr1  is not null or addr2  is not null or addr3  is not null or state  is not null or (pcode is not null and pcode <> 0)))
 or (use_postal_flag = 'Y' and (paddr1 is not null or paddr2 is not null or paddr3 is not null or pstate is not null or (ppcode is not null and ppcode <> 0))))
and op <> 'D'
and id not in ('2204708', '2218082', '2225918', '2685267')