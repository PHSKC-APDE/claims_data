##Code to create ref.provider_nppes_apde_load
##Lookup table for provider NPIs and other information
##Reference: https://download.cms.gov/nppes/NPI_Files.html
##Eli Kern (PHSKC-APDE)
##2020-10

##Updates:

#1/3/2021 - added geo_hash_raw to ref.provider_nppes_apde_load
#12/30/2026 JL - removed geocoding section and updated table name

#### Set up global parameter and call in libraries ####
options(max.print = 350, tibble.print_max = 50, warning.length = 8170, scipen = 999)
library(pacman)
pacman::p_load(tidyverse, lubridate, odbc, RCurl, configr, glue, data.table)

##### Connect to SQL Servers #####
conn <- apde.connect::connect()


##### ONLY STEP: Subset columns, rows, and add new variables #####
#Subset national NPPES table to only providers with practice location in WA state
#Subset columns
#Create variables for primary and secondary taxonomy

# Remove table if it exists
tbl_name <- DBI::Id(schema = "ref", table = "provider_nppes_apde")
try(dbRemoveTable(conn, tbl_name), silent = T)

# Create new table, keep subset of columns, and create new variables as needed
dbSendQuery(conn = conn, 

"---------------------------
--Step 1: Pull out and reshape provider taxonomy columns
---------------------------
if object_id('tempdb..#tax_long') is not null drop table #tax_long;
select distinct npi, taxonomy, taxonomy_number
into #tax_long
from (
	select cast(npi as bigint) as npi, 
	  case when healthcare_provider_taxonomy_code_1 = '' then null else healthcare_provider_taxonomy_code_1 end as [01],
		case when healthcare_provider_taxonomy_code_2 = '' then null else healthcare_provider_taxonomy_code_2 end as [02],
		case when healthcare_provider_taxonomy_code_3 = '' then null else healthcare_provider_taxonomy_code_3 end as [03],
		case when healthcare_provider_taxonomy_code_4 = '' then null else healthcare_provider_taxonomy_code_4 end as [04],
		case when healthcare_provider_taxonomy_code_5 = '' then null else healthcare_provider_taxonomy_code_5 end as [05],
		case when healthcare_provider_taxonomy_code_6 = '' then null else healthcare_provider_taxonomy_code_6 end as [06],
		case when healthcare_provider_taxonomy_code_7 = '' then null else healthcare_provider_taxonomy_code_7 end as [07],
		case when healthcare_provider_taxonomy_code_8 = '' then null else healthcare_provider_taxonomy_code_8 end as [08],
		case when healthcare_provider_taxonomy_code_9 = '' then null else healthcare_provider_taxonomy_code_9 end as [09],
		case when healthcare_provider_taxonomy_code_10 = '' then null else healthcare_provider_taxonomy_code_10 end as [10],
		case when healthcare_provider_taxonomy_code_11 = '' then null else healthcare_provider_taxonomy_code_11 end as [11],
		case when healthcare_provider_taxonomy_code_12 = '' then null else healthcare_provider_taxonomy_code_12 end as [12],
		case when healthcare_provider_taxonomy_code_13 = '' then null else healthcare_provider_taxonomy_code_13 end as [13],
		case when healthcare_provider_taxonomy_code_14 = '' then null else healthcare_provider_taxonomy_code_14 end as [14],
		case when healthcare_provider_taxonomy_code_15 = '' then null else healthcare_provider_taxonomy_code_15 end as [15]
	from claims.tmp_provider_nppes_load
) as a
unpivot(taxonomy for taxonomy_number in ([01], [02], [03], [04], [05], [06], [07], [08], [09], [10], [11], [12], [13], [14], [15])) as taxonomy;


---------------------------
--Step 2: Pull out and reshape provider taxonomy primary flag columns
---------------------------
if object_id('tempdb..#tax_primary_flag_long') is not null drop table #tax_primary_flag_long;
select distinct npi, primary_flag, taxonomy_number
into #tax_primary_flag_long
from (
	select cast(npi as bigint) as npi, 
	  case when healthcare_provider_primary_taxonomy_switch_1 = '' then null else healthcare_provider_primary_taxonomy_switch_1 end as [01],
		case when healthcare_provider_primary_taxonomy_switch_2 = '' then null else healthcare_provider_primary_taxonomy_switch_2 end as [02],
		case when healthcare_provider_primary_taxonomy_switch_3 = '' then null else healthcare_provider_primary_taxonomy_switch_3 end as [03],
		case when healthcare_provider_primary_taxonomy_switch_4 = '' then null else healthcare_provider_primary_taxonomy_switch_4 end as [04],
		case when healthcare_provider_primary_taxonomy_switch_5 = '' then null else healthcare_provider_primary_taxonomy_switch_5 end as [05],
		case when healthcare_provider_primary_taxonomy_switch_6 = '' then null else healthcare_provider_primary_taxonomy_switch_6 end as [06],
		case when healthcare_provider_primary_taxonomy_switch_7 = '' then null else healthcare_provider_primary_taxonomy_switch_7 end as [07],
		case when healthcare_provider_primary_taxonomy_switch_8 = '' then null else healthcare_provider_primary_taxonomy_switch_8 end as [08],
		case when healthcare_provider_primary_taxonomy_switch_9 = '' then null else healthcare_provider_primary_taxonomy_switch_9 end as [09],
		case when healthcare_provider_primary_taxonomy_switch_10 = '' then null else healthcare_provider_primary_taxonomy_switch_10 end as [10],
		case when healthcare_provider_primary_taxonomy_switch_11 = '' then null else healthcare_provider_primary_taxonomy_switch_11 end as [11],
		case when healthcare_provider_primary_taxonomy_switch_12 = '' then null else healthcare_provider_primary_taxonomy_switch_12 end as [12],
		case when healthcare_provider_primary_taxonomy_switch_13 = '' then null else healthcare_provider_primary_taxonomy_switch_13 end as [13],
		case when healthcare_provider_primary_taxonomy_switch_14 = '' then null else healthcare_provider_primary_taxonomy_switch_14 end as [14],
		case when healthcare_provider_primary_taxonomy_switch_15 = '' then null else healthcare_provider_primary_taxonomy_switch_15 end as [15]
	from claims.tmp_provider_nppes_load
) as a
unpivot(primary_flag for taxonomy_number in ([01], [02], [03], [04], [05], [06], [07], [08], [09], [10], [11], [12], [13], [14], [15])) as primary_flag;


---------------------------
--Step 3: Join taxonomy and primary flag columns into new table
---------------------------
if object_id('tempdb..#tax_long_joined') is not null drop table #tax_long_joined;
select a.npi, a.taxonomy, a.taxonomy_number, b.primary_flag
into #tax_long_joined
from #tax_long as a
left join #tax_primary_flag_long as b
on (a.npi = b.npi) and (a.taxonomy_number = b.taxonomy_number);


---------------------------
--Step 4: Collapse table to distinct taxonomy codes by NPI
---------------------------
if object_id('tempdb..#tax_distinct') is not null drop table #tax_distinct;
select npi, taxonomy, max(case when primary_flag = 'Y' then 1 else 0 end) as primary_flag
into #tax_distinct
from #tax_long_joined
group by npi, taxonomy;

--Add a new taxonomy # column based on order of taxonomies A-Z (after primary taxonomy)
if object_id('tempdb..#tax_ranked') is not null drop table #tax_ranked;
select *, rank() over (partition by npi order by primary_flag desc, taxonomy) as taxonomy_number
into #tax_ranked
from #tax_distinct;


---------------------------
--Step 5: Create three taxonomy fields for each NPI
---------------------------
if object_id('tempdb..#tax_final') is not null drop table #tax_final
select a.npi, a.taxonomy as taxonomy_1, b.taxonomy as taxonomy_2, c.taxonomy as taxonomy_3, a.primary_flag as taxonomy_primary_flag
into #tax_final
from (select * from #tax_ranked where primary_flag = 1 or taxonomy_number = 1) as a
left join (select * from #tax_ranked where taxonomy_number = 2) as b
on a.npi = b.npi
left join (select * from #tax_ranked where taxonomy_number = 3) as c
on a.npi = c.npi;


---------------------------
--Step 5: Join taxonomy information to remainder of desired columns, create address hash, and insert into persistent table shell
---------------------------
select cast(a.npi as bigint) as npi,
	a.entity_type_code,
	case when a.name_org = '' then null else a.name_org end as name_org,
	case when a.name_last = '' then null else a.name_last end as name_last,
	case when a.name_first = '' then null else a.name_first end as name_first,
	case when a.name_middle = '' then null else a.name_middle end as name_middle,
	case when a.credential = '' then null else a.credential end as credential,
	case when a.name_org_other = '' then null else a.name_org_other end as name_org_other,
	a.name_org_other_type_code,
	case when a.address_practice_first = '' then null else a.address_practice_first end as address_practice_first,
	case when a.address_practice_second = '' then null else a.address_practice_second end as address_practice_second,
	case when a.address_practice_city = '' then null else a.address_practice_city end as address_practice_city,
	case when a.address_practice_state = '' then null else a.address_practice_state end as address_practice_state,
	a.address_practice_zip_code,
	case when a.address_practice_state = 'WA' or a.address_practice_state = 'WASHINGTON' then 1 else 0 end as geo_wa,
	/*CONVERT(char(64), HASHBYTES('SHA2_256',
	  CAST(UPPER(CONCAT(a.address_practice_first, '|', a.address_practice_second, '|', a.address_practice_city, '|', a.address_practice_state, '|', 
	  left(a.address_practice_zip_code, 5))) AS VARCHAR(1275))),2) AS geo_hash_raw,*/
	cast(a.enumeration_date as date) as enumeration_date,
	cast(a.last_update as date) as last_update,
	case when a.entity_type_code is null and a.deactivation_date is not null then 1 else 0 end as deactivation_flag,
	case when a.deactivation_date = '' then null
	  else cast(a.deactivation_date as date) end as deactivation_date,
	case when a.gender_code = '' then null else a.gender_code end as gender_code,
	b.taxonomy_1,
	b.taxonomy_2,
	b.taxonomy_3,
	b.taxonomy_primary_flag,
	case when a.is_sole_proprietor = '' then null else a.is_sole_proprietor end as is_sole_proprietor,
	case when a.is_organization_subpart = '' then null else a.is_organization_subpart end as is_organization_subpart,
	case when a.parent_organization_lbn = '' then null else a.parent_organization_lbn end as parent_organization_lbn,
	getdate() as last_run

into ref.provider_nppes_apde
from claims.tmp_provider_nppes_load as a
left join #tax_final as b
on cast(a.npi as bigint) = b.npi;")




