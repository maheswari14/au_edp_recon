select  count(*) as source_count,0 as exception_count,'NA' as comments
from mdm.c_role_service_i
where eng_active = 1  