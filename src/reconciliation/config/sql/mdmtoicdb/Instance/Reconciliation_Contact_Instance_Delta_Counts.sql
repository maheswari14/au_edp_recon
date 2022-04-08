/*drop table if exists MDM_Automated_Regression_Status;
CREATE TABLE MDM_Automated_Regression_Status
(JIRA_Test_Case_Id  VARCHAR NOT NULL,Step_No VARCHAR NOT NULL, MDM_Entity VARCHAR NOT NULL,MDM_Process VARCHAR NOT NULL,TC_Description VARCHAR NOT NULL,Test_Status VARCHAR NOT NULL);
*/
-------------------------------------------*****Src_Tgt_Count*****-------------------------------------------
With a as
(select count(*) from  icdb_mdm.instance_contact i 
where mdm_active = true
EXCEPT 
select count(*)
from mdm.c_contact_i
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
Select 'PG-13876','Instance','ContactDelta','Src_Tgt_Count_Comparison','Procura',TESTING_STATUS
from c; 

------------------------------------------------*****create_date*****----------------------------------------------------
with a as(
select * from  
icdb_mdm.instance_contact 
where mdm_active = true
)
, b as( 
select count(*) as Fail_cnt
from a
join mdm.c_contact_i ci
on ci.source_id = a.source_system_id and ((to_char(a.create_date,'DD/MM/YYYY')  <> to_char(ci.eng_ctdt,'DD/MM/YYYY')))
where ci.eng_active = 1 
)
,c as
(select 
case when Fail_cnt = 0 then 'PASS' ELSE 'FAIL' end as  TESTING_STATUS
from 
b)

--Insert into  MDM_Automated_Regression_Status
Select 'PG-13876','Instance','ContactDelta','Src_Tgt_CreateDt_Count_Comp','Procura',TESTING_STATUS
from c; 

------------------------------------------------**********----------------------------------------------------

