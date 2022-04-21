select count(*) as target_count
 from mdm.c_address_i
 where eng_system = 'PeoplePoint'
 and  src_address_type = 'R'
 and eng_active = 1