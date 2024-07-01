select count(*) as target_count
 from mdm.c_address_i
 where eng_source_system = 'PeoplePoint'
 and  src_address_type = 'R'
 and eng_active = 1
 and participant_id not in ('CUS0000207','CUS0000814')