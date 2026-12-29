# FWF's award-ID rules as data (oxjob #1765; read by lib/fwf_ids.py)

From FWF's own guide: `fwf_award_format_description` and `fwf_awards_infos.xlsx`, sent by FWF's Data Management team to Kyle,
forwarded 9 Dec 2026 "in case this is helpful context for the ingest pipelines".

- `schemes.csv`: FWF's 59 funding schemes (`status` fwf, sheet `funding_schemes`, with FWF's English names). The guide adds the
  schemes FWF does not fund (`not_fwf`): LAP ("connected to our F-awards, but not funded by us") and BAS COM DL IPN K NFG OOE TST
  ("the FWF conducted the evaluation process on behalf of someone else"). `parts` = 1 for CM F FG S ZK: "a complex structure
  with sub-awards", cited as the main id plus two digits 00-25.
  `digits`: how many digits FWF's own numbers of the scheme have (its 20,787 records in the 14 Dec 2026 Open API pull and the
  guide's `valid_awards_not_in_OpenAPI`; for a scheme with parts, the main id's). P also has 4: P1000-P9999 came before the API's
  first P number, P10186. Blank (APL, RIE): no FWF number seen, so rule 5 names none.
- `suffixes.csv`: the 151 internal suffixes researchers add (sheet `valid_suffix`): DOC46-B21 is DOC46.
- `ids.csv`: ids the guide names: W9/W10/W11 for W901/W1001/W1101, and the 14 F/FG grants FWF registered with 00 (FG37 for FG3700).
- `aliases.csv`: scheme names researchers write instead of the abbreviation (START for Y or STA, SFB for F, DOC.fund for DOC,
  ESPRIT for ESP). `pattern` is read at the number's start; `on` = 0 rows are read only when config `fwf_ids.aliases_on` names
  their word. DK (Doktoratskolleg) is not in FWF's guide and stays 0 until Rohan says yes. `exact` = 1 (DK only) reads the
  alias's number as FWF's id as written, never through a named or main id: the 9 Dec census of all 88 DK records held out
  exactly the two that went through ids.csv ('Project DK9', a sub-project of W1214, read as W9 = W901).

A change here changes what the Nightly folds: keep each row traceable to FWF's guide, or say where it came from in `source`.
