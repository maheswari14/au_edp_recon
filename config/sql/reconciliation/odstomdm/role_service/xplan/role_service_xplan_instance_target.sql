select count(*) as target_count
from mdm.c_role_service_i
where  eng_source_system = 'Xplan' and eng_active = 1