select count(*) as source_count, 0 as exception_count, 'source table: adviser_data' as comments
from xplan.adviser_data 
where current_adv_type = 'AUFA';