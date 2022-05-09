select count(*)  as source_count, 0 as exception_count, 'NA' as comments 
from ec.employee employee
where trim(both(employee.phone_number)) <> ''
and lower(trim(employee.phone_number)) is not null
and (employee.area_cd is null or employee.area_cd is not null) 
and op <> 'D'
