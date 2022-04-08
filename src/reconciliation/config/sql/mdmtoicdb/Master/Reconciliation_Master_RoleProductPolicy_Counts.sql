With a as
(select count(*) from  icdb_mdm.master_role_product_policy 
where mdm_active = true 
EXCEPT 
select count(*)
from mdm.c_role_product_policy_au_masters
where eng_active = 1 
)
,b as
(select count(*) as Fail_cnt
from a)
,c as
(SELECT 
case when Fail_cnt = 0 then 'PASS' ELSE 'FAIL' end as  TESTING_STATUS
from 
b) 

--Insert into  MDM_Automated_Regression_Status
Select 'PG-13876','Master','RoleProductPolicy','Src_Tgt_Count_Comparison','ICDB_Export',TESTING_STATUS
from c

Select * from MDM_Automated_Regression_Status;
