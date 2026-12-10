# Golden trials: real ClinicalTrials.gov records in the clinical-trials schema

Built by `work/build_contract.py` (oxjob #3244) from the ClinicalTrials.gov API v2, fetched 2026-12-10 CT; picks pinned in `picks.json`. Each file is what the **registry parse** alone gives: every institution and author is "assigned or raw" (`id: null`, the printed name kept), link lists and counts are empty, and `id` is the placeholder `https://openalex.org/R_TBD` (minted by the build). The full record after matching and links: `examples/` (five trials matched by hand).

| Study | Edge case | Status | Phases | Sites | Investigators |
|---|---|---|---|---|---|
| [NCT01131676](NCT01131676.json) | 615 sites, 42 countries, EudraCT secondary ID (EMPA-REG OUTCOME) | Completed | Phase 3 | 615 | 0 |
| [NCT04381936](NCT04381936.json) | Three registries cite each other; platform trial (RECOVERY) | Recruiting | Phase 3 | 16 | 1 |
| [NCT00593450](NCT00593450.json) | NIH grant in secondary IDs, results posted (CATT) | Completed | Phase 3 | 59 | 5 |
| [NCT01114269](NCT01114269.json) | Observational cohort, two NIH grants, no phase (PRE-DETERMINE) | Active, not recruiting | none | 90 | 1 |
| [NCT03769025](NCT03769025.json) | Two phases (phase 1 and 2) | Completed | Phase 1, Phase 2 | 1 | 2 |
| [NCT02686697](NCT02686697.json) | Two phases (phase 2 and 3) | Completed | Phase 2, Phase 3 | 1 | 1 |
| [NCT03973125](NCT03973125.json) | Early phase 1 | null (last known: Recruiting; raw UNKNOWN) | Early Phase 1 | 1 | 1 |
| [NCT03151525](NCT03151525.json) | Phase 4 | null (last known: Recruiting; raw UNKNOWN) | Phase 4 | 1 | 0 |
| [NCT05066425](NCT05066425.json) | Status UNKNOWN (last known recruiting) | null (last known: Recruiting; raw UNKNOWN) | none | 1 | 0 |
| [NCT05542225](NCT05542225.json) | Status UNKNOWN (last known active, not recruiting) | null (last known: Active, not recruiting; raw UNKNOWN) | none | 1 | 0 |
| [NCT02506400](NCT02506400.json) | Status WITHHELD | null (last known: None; raw WITHHELD) | none | 0 | 0 |
| [NCT06413225](NCT06413225.json) | Withdrawn (enrollment 0) | Withdrawn | none | 2 | 0 |
| [NCT02989168](NCT02989168.json) | Terminated (has a reason for stopping) | Terminated | Phase 2 | 9 | 0 |
| [NCT00708825](NCT00708825.json) | Suspended | Suspended | none | 1 | 1 |
| [NCT06011460](NCT06011460.json) | Enrolling by invitation | Enrolling by invitation | none | 1 | 1 |
| [NCT06749925](NCT06749925.json) | Not yet recruiting (estimated dates) | Not yet recruiting | Phase 3 | 0 | 0 |
| [NCT06626503](NCT06626503.json) | Recruiting | Recruiting | Phase 3 | 4 | 1 |
| [NCT04708418](NCT04708418.json) | Active, not recruiting | Active, not recruiting | Phase 2 | 187 | 1 |
| [NCT04598776](NCT04598776.json) | Observational patient registry | Completed | none | 1 | 1 |
| [NCT01398085](NCT01398085.json) | ISRCTN or other registry number in secondary IDs | Active, not recruiting | Phase 2, Phase 3 | 36 | 1 |
| [NCT07796646](NCT07796646.json) | CTIS number in secondary IDs | Not yet recruiting | Phase 2 | 0 | 0 |
| [NCT04413591](NCT04413591.json) | NIH grant number in secondary IDs | Completed | none | 1 | 1 |
| [NCT00394576](NCT00394576.json) | Other grant number in secondary IDs | Completed | none | 1 | 1 |
| [NCT04178525](NCT04178525.json) | Lead sponsor class INDUSTRY, many collaborators | Terminated | none | 5 | 1 |
| [NCT00341991](NCT00341991.json) | Lead sponsor class NIH | Completed | none | 1 | 1 |
| [NCT07099625](NCT07099625.json) | Lead sponsor class FED | Not yet recruiting | none | 2 | 1 |
| [NCT02556060](NCT02556060.json) | Lead sponsor class OTHER_GOV | Completed | Phase 2, Phase 3 | 1 | 1 |
| [NCT00047125](NCT00047125.json) | Lead sponsor class NETWORK | Completed | Phase 3 | 262 | 5 |
| [NCT00361036](NCT00361036.json) | Lead sponsor class INDIV (a person) | Completed | Phase 1 | 2 | 1 |
| [NCT01007071](NCT01007071.json) | Sub-investigator official | Completed | Phase 3 | 1 | 2 |
| [NCT03125525](NCT03125525.json) | No sites listed | Completed | none | 0 | 1 |
| [NCT03519711](NCT03519711.json) | Removed countries | Completed | Phase 1, Phase 2 | 4 | 1 |
| [NCT05807191](NCT05807191.json) | Infants: maximum age under a year | Completed | none | 2 | 1 |
| [NCT07095725](NCT07095725.json) | Female only | Recruiting | none | 1 | 4 |
| [NCT03143725](NCT03143725.json) | Male only | Completed | Phase 1 | 1 | 1 |
| [NCT04482725](NCT04482725.json) | Healthy volunteers | Completed | Phase 1 | 1 | 0 |
| [NCT01629823](NCT01629823.json) | Device intervention, sham comparator | Completed | none | 18 | 1 |
| [NCT07175025](NCT07175025.json) | Behavioral intervention, no-intervention arm | Recruiting | none | 1 | 1 |
| [NCT04139525](NCT04139525.json) | Biological intervention | null (last known: Active, not recruiting; raw UNKNOWN) | none | 1 | 1 |
| [NCT02182687](NCT02182687.json) | Procedure and radiation | Completed | Phase 2 | 1 | 1 |
| [NCT02839525](NCT02839525.json) | Dietary supplement | Completed | none | 1 | 1 |
| [NCT00900523](NCT00900523.json) | Genetic intervention | Completed | none | 0 | 1 |
| [NCT06829277](NCT06829277.json) | Combination product | Completed | none | 1 | 2 |
| [NCT04163250](NCT04163250.json) | Diagnostic test | Completed | none | 1 | 0 |
| [NCT00001230](NCT00001230.json) | Old record, registered before 2001 (no enrollment type) | Active, not recruiting | none | 1 | 1 |
| [NCT02173925](NCT02173925.json) | Sites in Iran and South Korea (ISO long names) | Completed | none | 1 | 1 |
| [NCT01685827](NCT01685827.json) | Site in the Democratic Republic of the Congo | Completed | Phase 2, Phase 3 | 10 | 1 |
| [NCT02646124](NCT02646124.json) | Results posted, phase 3 drug RCT | Completed | Phase 2, Phase 3 | 1 | 0 |
| [NCT03213925](NCT03213925.json) | Non-randomized interventional | null (last known: Recruiting; raw UNKNOWN) | Phase 2 | 1 | 0 |
| [NCT01997125](NCT01997125.json) | Single-group interventional, no allocation | Completed | none | 1 | 1 |

Left out of the entity (renderer returns nothing; listed in `excluded.json`): NCT00811525 (Expanded access (left out of the entity)), NCT00905593 (Expanded access (left out of the entity))
