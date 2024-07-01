select count(*) as target_count
from mdm.c_role_product_policy_i
where eng_source_system = 'SAM' and eng_active!='0'