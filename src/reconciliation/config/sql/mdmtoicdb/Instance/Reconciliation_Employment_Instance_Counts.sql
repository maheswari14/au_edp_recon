/*drop table if exists MDM_Automated_Regression_Status;
CREATE TABLE MDM_Automated_Regression_Status
(JIRA_Test_Case_Id  VARCHAR NOT NULL,Step_No VARCHAR NOT NULL, MDM_Entity VARCHAR NOT NULL,MDM_Process VARCHAR NOT NULL,TC_Description VARCHAR NOT NULL,Test_Status VARCHAR NOT NULL);
*/
-------------------------------------------*****PROCURA*****-------------------------------------------

With a as
(select count(*) from  icdb_mdm.instance_employment
where mdm_active = true
EXCEPT 
select count(*)
from mdm.c_employment_i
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
Select 'PG-13876','Instance','Employment','Src_Tgt_Count_Comparison','ICDB_Export',TESTING_STATUS
from c;

-------------------------------------------*****position_entry_date*****-------------------------------------------

select * from MDM_Automated_Regression_Status;
