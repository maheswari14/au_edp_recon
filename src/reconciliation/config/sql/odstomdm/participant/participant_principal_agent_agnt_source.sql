select count(*) as source_count, 0 as exception_count, 'NA' as comments
from principal.agnt
where fd_flag = 'Y';