with a as (
select client_id, change_timestamp, md5(to_utf8(concat_ws('|',lastname,firstname,middlename,salutation,alias,permaddr_1,permaddr_2,perm_city,perm_prov,perm_post,perm_cntry,home_phone,work_phone,fax,cast(birthdate as varchar),marital,gender,comments,pridoctor,pridiag,referral,cast(ref_date as varchar),ref_reason,cast(intakedate as varchar),cast(intaketime as varchar),cast(res_date as varchar),curr_addr1,curr_addr2,curr_city,curr_prov,curr_post,curr_cntry,area,emp_addr_1,emp_addr_2,emp_city,emp_post,emp_cntry,emp_phone1,emp_ext1,emp_phone2,occupation,dirchome,res_type,living_arr,cast(admissdate as varchar),equippres,pricontact,prilang,intakeuser,workext,notifyuser,dirphome,sameasperm,empprov,empplace,code,lookup_id,attendance,branch_id,alert_type_id,pin,refusal,currestype,aux_id,mailaddr,cast(reptype as varchar),chguser,emailaddr,vitals,checkedout,chkoutuser_id,ethnicity,ccell,cpager,related,cast(decdate as varchar),consentgiven,estbirthdate,countryofbirth,props,refrestype,timezone,timezonedaysavings,tzid,curr_addr_id,perm_addr_id))) as md5_value 
from raw_zone_{{arguments.env}}_procura.raw_procura_dbo_clients
where attendance = 'F')

,deceased_client as (
select distinct clt.dept_id, clt.cltvisitor_id, clt.status
from raw_zone_{{arguments.env}}_procura.raw_procura_dbo_cltdept clt
left join raw_zone_{{arguments.env}}_procura.raw_procura_dbo_departments dep
on clt.dept_id = dep.dept_id 
where clt.status = 'T' and cast(date(clt.change_timestamp) as varchar) = '{{arguments.workflow_execution_dt}}')

,b as (
select client_id, change_timestamp, md5_value, rank() over (partition by client_id order by change_timestamp desc) as rn
from a
where cast(date(change_timestamp) as varchar) < '{{arguments.workflow_execution_dt}}')

,md5_today as (
select client_id, change_timestamp, md5_value 
from a
where cast(date(change_timestamp) as varchar) = '{{arguments.workflow_execution_dt}}')


,md5_earlier as (
select client_id, change_timestamp, md5_value
from b where rn = 1)

,c as (
select distinct t.client_id
from md5_today t
join md5_earlier e on t.client_id = e.client_id
join deceased_client dec on dec.cltvisitor_id = e.client_id
where t.md5_value = e.md5_value)

,d as (
select client_id from a where cast(date(change_timestamp) as varchar) = '{{arguments.workflow_execution_dt}}'
except 
select client_id from c)

select count(*) as source_count, 0 as exception_count ,'NA' as comments 
from d