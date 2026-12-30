exists(array(regexp_replace(regexp_replace(regexp_replace(regexp_replace(UPPER(TRIM({number})), '\\\\U2[0-9A-F]{3}', '-'), '[\\u2010-\\u2015\\u2212\\uFE58\\uFE63\\uFF0D\\uF000-\\uF8FF]', '-'), '[\\u00A0\\u1680\\u2000-\\u200B\\u202F\\u205F\\u3000]', ' '), '  +', ' ')), _n -> coalesce(CASE
  WHEN {funder} = 4320321001 THEN (_n rlike '(?<!\\d)\\d{8}(?!\\d)' or _n rlike '(?<![A-Z0-9])U\\d{7}(?!\\d)' or regexp_replace(_n,' ','') rlike '(?<!\\d)\\d{8}(?!\\d)' or _n rlike '^8\\d{10}$')
    OR (COALESCE(NULLIF(regexp_extract(_n, '(?<![A-Z0-9])(U\\d{7})(?!\\d)', 1), ''), NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{8})(?!\\d)', 1), ''), NULLIF(regexp_extract(regexp_replace(_n,' ',''), '(?<!\\d)(\\d{8})(?!\\d)', 1), ''))) IS NOT NULL
  WHEN {funder} = 4320332161 THEN (_n rlike '[A-Z]\\d{2} ?-?[A-Z]{2} ?-?\\d{5,6}' or _n rlike '^[A-Z]{2} ?-?\\d{5,6}')
    OR (CASE WHEN NULLIF(regexp_extract(_n, '([A-Z]{2}) ?-?(\\d{5,6})(?!\\d)', 1), '') IS NOT NULL THEN CONCAT(regexp_extract(_n,'([A-Z]{2}) ?-?(\\d{5,6})(?!\\d)',1), LPAD(regexp_extract(_n,'([A-Z]{2}) ?-?(\\d{5,6})(?!\\d)',2),6,'0')) END) IS NOT NULL
  WHEN {funder} = 4320306076 THEN (_n rlike '^([A-Z]{2,5}[ -]?)?\\d{7}$' or _n rlike '^[A-Z]{2,5}[ -]?\\d{2}[ -]\\d{5}$')
    OR (COALESCE(NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{7})(?!\\d)', 1), ''), CASE WHEN _n rlike '^[A-Z]{2,5}[ -]?\\d{2}[ -]\\d{5}$' THEN CONCAT(regexp_extract(_n,'(\\d{2})[ -]\\d{5}$',1), regexp_extract(_n,'(\\d{5})$',1)) END)) IS NOT NULL
  WHEN {funder} = 4320334764 THEN (_n rlike '^(KAKENHI|JP|NO\\.?|GRANT)?[ -]*(\\d{2}[A-Z]\\d{5}|\\d{8})$' or regexp_replace(_n,' ','') rlike '^(KAKENHI|JP|NO\\.?|GRANT)?(\\d{2}[A-Z]\\d{5}|\\d{8})$')
    OR (COALESCE(NULLIF(regexp_extract(_n, '^(?:KAKENHI|JP|NO\\.?|GRANT)?[ -]*(\\d{2}[A-Z]\\d{5}|\\d{8})$', 1), ''), NULLIF(regexp_extract(regexp_replace(_n,' ',''), '^(?:KAKENHI|JP|NO\\.?|GRANT)?(\\d{2}[A-Z]\\d{5}|\\d{8})$', 1), ''))) IS NOT NULL
  WHEN {funder} = 4320320879 THEN (_n rlike '^(SFB|TRR|CRC|EXC|GRK|RTG|FOR|SPP|INST|NFDI|KFO|FZT) ?/?-?\\d+' or _n rlike '^(DFG[ -])?[A-Z]{1,4} ?\\d{2,4}(/\\d+)?(-\\d+)?( .*)?$' or _n rlike '(?<!\\d)\\d{9}(?!\\d)')
    OR (NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{9})(?!\\d)', 1), '')) IS NOT NULL
  WHEN {funder} = 4320322795 THEN (regexp_replace(regexp_replace(_n,'^(MOST|NSC|NSTC)[ -]*',''),'[ -]','') rlike '^\\d{6,7}[A-Z]\\d{6}(MY\\d)?E?\\d?$' or _n rlike '^(MOST|NSC|NSTC)?[ -]*\\d{2,3}[ -]+\\d{4}[ -]+[A-Z0-9][ -]+[A-Z0-9]{3,4}[ -]+\\d{3}([ -]+MY\\d)?([ -]+[A-Z0-9]{1,3})?[ -]*$')
  WHEN {funder} = 4320320997 THEN (_n rlike '(?<!\\d)\\d{2,4}/\\d{4,5}-\\d(?!\\d)')
    OR (CASE WHEN NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{2,4})/(\\d{4,5})-(\\d)(?!\\d)', 1), '') IS NOT NULL THEN CONCAT(RIGHT(regexp_extract(_n,'(?<!\\d)(\\d{2,4})/(\\d{4,5})-(\\d)(?!\\d)',1),2),'/',LPAD(regexp_extract(_n,'(?<!\\d)(\\d{2,4})/(\\d{4,5})-(\\d)(?!\\d)',2),5,'0'),'-',regexp_extract(_n,'(?<!\\d)(\\d{2,4})/(\\d{4,5})-(\\d)(?!\\d)',3)) END) IS NOT NULL
  WHEN {funder} = 4320334779 THEN (_n rlike '^[A-Z0-9 ./-]+$' and (_n rlike '/' or _n rlike '^\\d{4}\\.\\d{5}\\.'))
  WHEN {funder} = 4320320300 THEN (_n rlike '^(GA ?N?°? ?)?\\d{6}$' or _n rlike '^101\\d{6}$' or _n rlike '-CT-\\d{4}-' or _n rlike '(FP[567]|H2020|HORIZON|MSCA|ERC|GA) ?N?°? ?-?\\d{6}')
    OR (COALESCE(NULLIF(regexp_extract(_n, '(?<!\\d)(101\\d{6})(?!\\d)', 1), ''), NULLIF(regexp_extract(_n, '(?<!\\d)(\\d{6})(?!\\d)', 1), ''))) IS NOT NULL
  WHEN {funder} = 4320334593 THEN (_n rlike '^[A-Z]{3,7}[ /-]?\\d{4}[ -]?\\d{4,6}$' or _n rlike '^[A-Z]{3,7}[ -]?\\d{4,6}([ -]{1,3}\\d{2,4})?$' or _n rlike '^\\d{5,6}([ -]?\\d{2,4})?$')
    OR (CASE WHEN regexp_replace(_n,' ','') rlike '[A-Z]{3,7}/?-?\\d{4}-?\\d{4,6}$' THEN CONCAT(regexp_extract(regexp_replace(_n,' ',''),'(\\d{4})-?\\d{4,6}$',1),'-',CAST(CAST(regexp_extract(regexp_replace(_n,' ',''),'(\\d{4,6})$',1) AS BIGINT) AS STRING)) WHEN _n rlike '^\\d{5,6}[ -]\\d{4}$' THEN CONCAT(regexp_extract(_n,'(\\d{4})$',1),'-',CAST(CAST(regexp_extract(_n,'^(\\d{5,6})',1) AS BIGINT) AS STRING)) END) IS NOT NULL
  WHEN {funder} = 4320320883 THEN (regexp_replace(_n,' ','') rlike '(ANR[-_]?)?\\d{2}[-_]?[A-Z0-9]{2,6}[-_]\\d{1,4}')
    OR (CASE WHEN NULLIF(regexp_extract(regexp_replace(_n,' ',''),'(?:ANR-?)?(\\d{2})-([A-Z0-9]{2,6})-(\\d{4})',1),'') IS NOT NULL THEN CONCAT(regexp_extract(regexp_replace(_n,' ',''),'(?:ANR-?)?(\\d{2})-([A-Z0-9]{2,6})-(\\d{4})',1),'-',regexp_extract(regexp_replace(_n,' ',''),'(?:ANR-?)?(\\d{2})-([A-Z0-9]{2,6})-(\\d{4})',2),'-',regexp_extract(regexp_replace(_n,' ',''),'(?:ANR-?)?(\\d{2})-([A-Z0-9]{2,6})-(\\d{4})',3)) END) IS NOT NULL
  WHEN {funder} = 4320320924 THEN (_n rlike '^[0-9A-Z]{0,8}[_-]?\\d{4,6}$' or _n rlike '^\\d{12}$')
    OR (CAST(CAST(CASE WHEN _n rlike '^\\d{12}$' THEN SUBSTR(_n,7) ELSE NULLIF(regexp_extract(_n, '(\\d{5,6})$', 1), '') END AS BIGINT) AS STRING)) IS NOT NULL
  WHEN {funder} = 4320311904 THEN (_n rlike '^\\d{5,6}([/_ ][A-Z][/_ ]\\d{2}[/_ ][A-Z])?$')
    OR (LPAD(NULLIF(regexp_extract(_n, '^(\\d{5,6})(?:[/_ ][A-Z](?:[/_ ]\\d{2})?([/_ ][A-Z])?)?$', 1), ''),6,'0')) IS NOT NULL
  WHEN {funder} = 4320334627 THEN (regexp_replace(_n,' ','') rlike '^EP/[A-Z0-9]{6,7}(/[0-9])?$' or _n rlike '^\\d{7}$')
  WHEN {funder} = 2461203286 THEN (regexp_replace(regexp_replace(_n,'^(MOST|NSC|NSTC)[ -]*',''),'[ -]','') rlike '^\\d{6,7}[A-Z]\\d{6}(MY\\d)?E?\\d?$' or _n rlike '^(MOST|NSC|NSTC)?[ -]*\\d{2,3}[ -]+\\d{4}[ -]+[A-Z0-9][ -]+[A-Z0-9]{3,4}[ -]+\\d{3}([ -]+MY\\d)?([ -]+[A-Z0-9]{1,3})?[ -]*$')
  WHEN {funder} = 4320334506 THEN (_n rlike '^#? ?(950[- ])?([A-Z]{2,4}[0-9]?[- ]?)?\\d{4,6}([-_]\\d+)?$')
    OR (CAST(CAST(NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'^[#]+ ?',''),'^(950[- ]|[A-Z]{2}[0-9](?=[0-9]{6}([-_][0-9]+)?$)|[A-Z]{3,4}([0-9]?[- #:]+)?|[A-Z]{2}[0-9]?[- #:]+)',''),'^(\\d{4,6})([-_]\\d+)?$',1),'') AS BIGINT) AS STRING)) IS NOT NULL
  WHEN {funder} = 4320306230 THEN (regexp_replace(_n,' ','') rlike '^\\d{2}[A-Z]{2,10}\\d{4,9}$' or _n rlike '^\\d{6,9}$')
  WHEN {funder} = 4320321091 THEN ((regexp_replace(_n,' ','') rlike '^(8888\\d|99999)\\.\\d{6}/\\d{4}-\\d{2}$' or regexp_replace(_n,' ','') rlike '^(BEX|PDSE|PNPD|PROEX|DS|AUX)-?\\d{3,7}([-/.]\\d{1,4}){0,3}$' or _n rlike '^\\d{1,4}/(19|20)\\d{2}$'))
    OR (NULLIF(regexp_extract(regexp_replace(_n,' ',''),'((8888\\d|99999)\\.\\d{6}/\\d{4}-\\d{2})', 1), '')) IS NOT NULL
  WHEN {funder} = 4320322511 THEN ((regexp_replace(_n,' ','') rlike '^(UMO-?|DEC-?)?20\\d{2}/\\d{2}/[A-Z]{1,2}/[A-Z]{2,3}\\d{1,2}/\\d{5}$' or _n rlike '^N ?N[A-Z]?\\d{3} ?\\d{6}$'))
    OR (NULLIF(regexp_extract(regexp_replace(_n,' ',''),'(20\\d{2}/\\d{2}/[A-Z]{1,2}/[A-Z]{2,3}\\d{1,2}/\\d{5})', 1), '')) IS NOT NULL
  WHEN {funder} = 4320306084 THEN (regexp_replace(regexp_replace(_n,'[ -]',''),'^DE(?=[A-Z]{2}[0-9])','') rlike '^((SC|EE|FE|AR|NE|NA|EM|OE|IA|PI|BI|CF|ET|SF|HS|DP|EW)\\d{7}|(FG|FC|AC|AI|GO|PS|EV|ER|AA)\\d{4}[A-Z]{1,2}\\d{4,6})$')
    OR (COALESCE(regexp_replace(NULLIF(regexp_extract(regexp_replace(_n,'10[.]13039/\\d+$',''), '((SC|EE|FE|AR|NE|NA|EM|OE|IA|PI|BI|CF|ET|SF|HS|DP|EW)[ -]*(?:\\d{7}(?!\\d)|000[4-9]\\d{3}(?=\\d(?!\\d)))|(FG|FC|AC|AI|GO|PS|EV|ER|AA)[ -]*\\d{2}[ -]*\\d{2}[ -]*[A-Z]{1,2}[ -]*(?:\\d(?: ?\\d){4}(?! ?\\d)|\\d{4,6}(?!\\d)))', 1), ''),'[ -]',''), NULLIF(regexp_extract(regexp_replace(regexp_replace(regexp_replace(_n,'10[.]13039/\\d+$',''),'[ -]',''),'^DE(?=[A-Z]{2}[0-9])',''), '((SC|EE|FE|AR|NE|NA|EM|OE|IA|PI|BI|CF|ET|SF|HS|DP|EW)\\d{7}(?!\\d)|(FG|FC|AC|AI|GO|PS|EV|ER|AA)\\d{4}[A-Z]{1,2}\\d{4,6}(?!\\d))', 1), ''))) IS NOT NULL
  WHEN {funder} = 4320324174 THEN (regexp_replace(_n,'[ -]','') rlike '^(ZR(19|20)\\d{2}[A-Z]{1,3}\\d{2,4}|\\d{4}ZR[A-Z][0-9A-Z]{5})$')
    OR (NULLIF(regexp_extract(regexp_replace(_n,'[ -]',''), '(ZR(19|20)\\d{2}[A-Z]{1,3}\\d{2,4}|\\d{4}ZR[A-Z][0-9A-Z]{5})', 1), '')) IS NOT NULL
  WHEN {funder} = 4320321114 THEN (((regexp_replace(_n,'[+ /-]','') rlike '^\\d{2}[0-9A-Z]{5,10}$' and regexp_replace(_n,'[+ /-]','') rlike '[A-Z]') or regexp_replace(_n,'[+ /-]','') rlike '^[A-Z]\\d{6}[A-Z0-9]{0,2}$'))
  WHEN {funder} = 4320321181 THEN (regexp_replace(_n,' ','') rlike '^(10\\.55776/|HTTPS?://(DX\\.)?DOI\\.ORG/10\\.55776/)?[A-Z]{1,3}\\d{3,7}(-[A-Z]\\d{1,3})?$')
  WHEN {funder} = 4320334923 THEN (regexp_replace(_n,' ','') rlike '^[A-Z]{2,4}\\d{2}(CIII)?[/-]\\d{1,5}$')
  WHEN {funder} = 4320335598 THEN (regexp_replace(_n,' ','') rlike '^(PID|PGC|RYC|RTI|CEX|TED|SEV|BES|FPU|FJC|IJC|CNS|EUR|EQC|PLEC|PDC)\\d{4}-\\d{5,6}([A-Z0-9/-]{0,12})?$')
  WHEN {funder} = 4320322581 THEN (regexp_replace(_n,'^(VR|DNR|GRANT)[ .:#-]*','') rlike '^(19|20)\\d{2}[- ]\\d{4,5}$')
  WHEN {funder} = 4320306101 THEN (regexp_replace(_n,'[ -]','') rlike '^80NSSC\\d{2}[KM]\\d{4}$' or regexp_replace(_n,'[ -]','') rlike '^NNX\\d{2}[A-Z]{2}\\d{2,3}[A-Z]?$' or regexp_replace(_n,'[ -]','') rlike '^(NAG|NAGW|NCC|NGT|NAS|NNG|NNH|NNJ)\\d{0,2}[A-Z]?\\d{3,6}[A-Z]{0,3}$')
  WHEN {funder} = 4320311405 THEN (_n rlike '^(JP)?\\d{2}[A-Z]{2}\\d{7}(H\\d{4})?$')
    OR (NULLIF(regexp_extract(_n,'^(?:JP)?(\\d{2}[A-Z]{2}\\d{7})(?:H\\d{4})?$',1),'')) IS NOT NULL
  WHEN {funder} = 4320306085 THEN (((regexp_replace(_n,'[ -]','') rlike '^([A-Z][A-Z0-9]{4}\\d{6}|\\d{2}[A-Z][A-Z0-9]\\d{4,5})$' and not regexp_replace(_n,'[ -]','') rlike '^[A-Z]\\d{2}[A-Z]{2}\\d{5,6}$') or regexp_replace(_n,'[ -]','') rlike '^(75[A-Z0-9]{9,13}|HHSN[A-Z0-9]{9,15})$'))
  WHEN {funder} = 4320334705 THEN ((regexp_replace(_n,' ','') rlike '^(ID|NHMRC)?[.:#-]*(APP|GNT)?\\d{6,7}$' or _n rlike '(?<![A-Z0-9])(APP|GNT) ?-?\\d{6,7}(?!\\d)'))
    OR (COALESCE(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(?:APP|GNT) ?-?(\\d{6,7})(?!\\d)',1),''), NULLIF(regexp_extract(regexp_replace(_n,' ',''),'^(?:ID|NHMRC)?[.:#-]*(\\d{6,7})$',1),''))) IS NOT NULL
  WHEN {funder} = 4320321006 THEN ((regexp_replace(regexp_replace(_n,'^((EXPRO|GA ?[CČ]R|GACR|CSF|GRANT|NO)[ .:#-]+)+',''),' ','') rlike '^(G[A-Z])?\\d{2}-\\d{5}[A-Z]$' or regexp_replace(regexp_replace(_n,'^((EXPRO|GA ?[CČ]R|GACR|CSF|GRANT|NO)[ .:#-]+)+',''),' ','') rlike '^(G[A-Z])?P?\\d{3}([/-])\\d{2}\\2[A-Z]?\\d{3,4}$' or regexp_replace(_n,' ','') rlike '(?<![0-9A-Z-])\\d{2}-\\d{5}[A-Z](?![0-9A-Z])'))
    OR (COALESCE(NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'^((EXPRO|GA ?[CČ]R|GACR|CSF|GRANT|NO)[ .:#-]+)+',''),' ',''),'^(?:G[A-Z])?(\\d{2}-\\d{5}[A-Z])$',1),''), NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'^((EXPRO|GA ?[CČ]R|GACR|CSF|GRANT|NO)[ .:#-]+)+',''),' ',''),'^(?:G[A-Z])?(P?\\d{3}/\\d{2}/[A-Z]?\\d{3,4})$',1),''), CASE WHEN regexp_extract(regexp_replace(_n,' ',''),'^(?:G[A-Z])?(P?\\d{3})-(\\d{2})-([A-Z]?\\d{3,4})$',1) != '' THEN CONCAT(regexp_extract(regexp_replace(_n,' ',''),'^(?:G[A-Z])?(P?\\d{3})-(\\d{2})-([A-Z]?\\d{3,4})$',1),'/',regexp_extract(regexp_replace(_n,' ',''),'^(?:G[A-Z])?(P?\\d{3})-(\\d{2})-([A-Z]?\\d{3,4})$',2),'/',regexp_extract(regexp_replace(_n,' ',''),'^(?:G[A-Z])?(P?\\d{3})-(\\d{2})-([A-Z]?\\d{3,4})$',3)) END, NULLIF(regexp_extract(regexp_replace(_n,' ',''),'(?<![0-9A-Z-])(\\d{2}-\\d{5}[A-Z])(?![0-9A-Z])',1),''))) IS NOT NULL
  WHEN {funder} = 4320322843 THEN (regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ','') rlike '^((19|20)\\d{2}|\\d{2})(JJ|JC|TP|RS|SK|NK|JK)\\d{4,5}$')
  WHEN {funder} = 4320338464 THEN ((regexp_replace(regexp_replace(_n,'^(NO|GRANT)[ .:#-]*',''),' ','') rlike '^L?[A-Z]{0,4}\\d{2}[A-Z]\\d{6}$' or regexp_replace(_n,' ','') rlike '^Y\\d{7,9}$' or regexp_replace(_n,' ','') rlike '^(19|20)\\d{2}C\\d{5}$'))
  WHEN {funder} = 4320334626 THEN ((regexp_replace(regexp_replace(_n,'^(MRC|UKRI|GRANT|NO)[ .:#-]*',''),'[ _/.-]','') rlike '^MR[A-Z0-9]{6,7}[0-9]{0,2}$' or regexp_replace(_n,'[ _/.-]','') rlike '^MC(UU|PC|EX|U|G|W)[A-Z0-9]{4,12}$' or regexp_replace(_n,'[ _/.-]','') rlike '^G[0-9]{6,7}$' or _n rlike '^\\d{7}$' or _n rlike '(?<![A-Z0-9])MR/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?(?![A-Z0-9])'))
    OR (COALESCE(regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(MR/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''), NULLIF(regexp_replace(regexp_replace(_n,'^(MRC|UKRI|GRANT|NO)[ .:#-]*',''),'[ _/.-]',''),''))) IS NOT NULL
  WHEN {funder} = 4320334629 THEN ((regexp_replace(regexp_replace(_n,'^(BBSRC|UKRI|GRANT|NO)[ .:#-]*',''),'[ _/.-]','') rlike '^BB[A-Z0-9]{6,7}[0-9]{0,2}$' or regexp_replace(_n,'[ _/.-]','') rlike '^BBS[A-Z]{1,3}[A-Z0-9]{7,9}$' or _n rlike '^\\d{7}$' or _n rlike '(?<![A-Z0-9])BBS?/ ?[A-Z0-9/]{6,14}(?![A-Z0-9])'))
    OR (COALESCE(regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(BBS?/ ?[A-Z0-9/]{6,14}?(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''), NULLIF(regexp_replace(regexp_replace(_n,'^(BBSRC|UKRI|GRANT|NO)[ .:#-]*',''),'[ _/.-]',''),''))) IS NOT NULL
  WHEN {funder} = 4320334631 THEN ((regexp_replace(regexp_replace(_n,'^(NERC|UKRI|GRANT|NO)[ .:#-]*',''),'[ _/.-]','') rlike '^NE[A-Z0-9]{6,7}[0-9]{0,2}$' or _n rlike '^\\d{7}$' or _n rlike '(?<![A-Z0-9])NE/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?(?![A-Z0-9])'))
    OR (COALESCE(regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(NE/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''), NULLIF(regexp_replace(regexp_replace(_n,'^(NERC|UKRI|GRANT|NO)[ .:#-]*',''),'[ _/.-]',''),''))) IS NOT NULL
  WHEN {funder} = 4320334632 THEN ((regexp_replace(regexp_replace(_n,'^(STFC|UKRI|GRANT|NO)[ .:#-]*',''),'[ _/.-]','') rlike '^(ST|PP)[A-Z0-9]{6,7}[0-9]{0,2}$' or _n rlike '^\\d{7}$' or _n rlike '(?<![A-Z0-9])(ST|PP)/ ?[A-Z0-9/]{6,9}(/[0-9]{1,2})?(?![A-Z0-9])'))
    OR (COALESCE(regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])((ST|PP)/ ?[A-Z0-9/]{6,9}?(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''), NULLIF(regexp_replace(regexp_replace(_n,'^(STFC|UKRI|GRANT|NO)[ .:#-]*',''),'[ _/.-]',''),''))) IS NOT NULL
  WHEN {funder} = 4320334630 THEN ((regexp_replace(regexp_replace(_n,'^(ESRC|GRANT|NO)[ .:#-]*',''),'[ _/.-]','') rlike '^ES[A-Z0-9]{6,7}[0-9]{0,2}$' or regexp_replace(_n,'[ _/.-]','') rlike '^(RES|PTA)[0-9]{9,12}$' or regexp_replace(_n,'[ _/.-]','') rlike '^UKRI[0-9]{3,4}$' or _n rlike '^\\d{7}$' or _n rlike '(?<![A-Z0-9])ES/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?(?![A-Z0-9])'))
    OR (COALESCE(regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(ES/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''), NULLIF(regexp_replace(regexp_replace(_n,'^(ESRC|UKRI[ .:#-]|GRANT|NO)[ .:#-]*',''),'[ _/.-]',''),''))) IS NOT NULL
  WHEN {funder} = 4320334609 THEN ((regexp_replace(regexp_replace(_n,'^(AHRC|GRANT|NO)[ .:#-]*',''),'[ _/.-]','') rlike '^AH[A-Z0-9]{6,7}[0-9]{0,2}$' or regexp_replace(_n,'[ _/.-]','') rlike '^UKRI[0-9]{3,4}$' or _n rlike '^\\d{7}$' or _n rlike '(?<![A-Z0-9])AH/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?(?![A-Z0-9])'))
    OR (COALESCE(regexp_replace(NULLIF(regexp_extract(_n,'(?<![A-Z0-9])(AH/ ?[A-Z0-9]{6,7}(/[0-9]{1,2})?)(?![A-Z0-9])',1),''),'[ /]',''), NULLIF(regexp_replace(regexp_replace(_n,'^(AHRC|UKRI[ .:#-]|GRANT|NO)[ .:#-]*',''),'[ _/.-]',''),''))) IS NOT NULL
  WHEN {funder} = 4320335087 THEN (regexp_replace(_n,' ','') rlike '^(PROJECT|GRANT|APP|NO)?[.:#-]*(\\d{5,8}|KTP\\d{6})$')
  WHEN {funder} = 4320319990 THEN ((regexp_replace(_n,' ','') rlike '^NIHR\\d{4,6}$' or (regexp_replace(regexp_replace(_n,'NIHR[- ]',''),' ','') rlike '^([A-Z]{2,6})?\\d{2}/\\d{2,4}/\\d{2,4}$' and not regexp_replace(regexp_replace(_n,'NIHR[- ]',''),' ','') rlike '^\\d{2}/(0[1-9]|1[0-2])/\\d{2,4}$') or (regexp_replace(regexp_replace(_n,'NIHR[- ]',''),' ','') rlike '^[A-Z][A-Z0-9]{0,5}(-[A-Z0-9]{1,6}){1,5}$' and not regexp_replace(_n,' ','') rlike '^(H2020|HORIZON|ORCID|DOI|ISBN)' and _n rlike '\\d{4}') or regexp_replace(_n,' ','') rlike '^[A-Z]{2,6}\\d{2,4}-\\d{2,4}$'))
    OR (COALESCE(NULLIF(regexp_extract(regexp_replace(regexp_replace(_n,'NIHR[- ]',''),' ',''),'^(?:[A-Z]{2,6})?(\\d{2}/\\d{2,4}/\\d{2,4})$',1),''), NULLIF(regexp_extract(regexp_replace(_n,'NIHR[- ]',''),'(?<![A-Z0-9-])([A-Z]{1,5}(?:-[A-Z0-9]{1,4}){0,3}-(?:19|20)\\d{2}-[0-9]{2,6}(?:-[A-Z0-9]{1,6}){0,2})(?![A-Z0-9-])',1),''), NULLIF(regexp_replace(regexp_replace(_n,'NIHR[- ]',''),' ',''),''))) IS NOT NULL
  WHEN {funder} = 4320306078 THEN (((regexp_replace(_n,'[-_ ]','') rlike '^[A-Z][A-Z0-9]{5}[0-9]{2}[A-Z0-9]{3,11}$' and not regexp_replace(_n,'[-_ ]','') rlike '^(GRANT|AWARD|CONTRACT|PROJECT|DODWID|H2020|HORIZON)' and not regexp_replace(_n,'[-_ ]','') rlike '^[A-Z]{2}[0-9]{9}$' and not regexp_replace(_n,'[-_ ]','') rlike '^[0-9]?[A-Z][0-9]{2}[A-Z]{2}[0-9]{5,6}$') or regexp_replace(_n,'[-_ ]','') rlike '^(BC|PC|OC|KC|NF|PR|CA|AL|AR|DM|GW|MB|MS|TS|VR|PT|RA|SC|EP|LC|RH|IS|CO)[0-9]{6}(P[0-9])?$' or regexp_replace(_n,'[- ]','') rlike '^(RC|ER|WP|MR)[0-9]{4}$'))
    OR (COALESCE(CASE WHEN NOT regexp_replace(_n,'[-_ ]','') rlike '^(GRANT|AWARD|CONTRACT|PROJECT|DODWID|H2020|HORIZON)' AND NOT regexp_replace(_n,'[-_ ]','') rlike '^[A-Z]{2}[0-9]{9}$' AND NOT regexp_replace(_n,'[-_ ]','') rlike '^[0-9]?[A-Z][0-9]{2}[A-Z]{2}[0-9]{5,6}$' THEN NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^([A-Z][A-Z0-9]{5}[0-9]{2}[A-Z0-9]{3,11})$',1),'') END, NULLIF(regexp_extract(regexp_replace(_n,'[- ]',''),'(?<![A-Z0-9])((?:W81XWH|W911NF|N00014|FA[0-9]{4}|HR0011|HDTRA[0-9]|DAMD[0-9]{2}|HT[0-9]{4})[0-9]{2}[A-Z0-9]{3,9})(?![A-Z0-9])',1),''))) IS NOT NULL
  WHEN {funder} = 4320338273 THEN ((regexp_replace(_n,'[- ]','') rlike '(?<![A-Z0-9])(W81XWH|DAMD[0-9]{2}|HT[0-9]{4}|CDMRPL)[0-9]{2}[A-Z0-9]{3,11}(?![A-Z0-9])' or regexp_replace(_n,'[-_ ]','') rlike '^(BC|PC|OC|KC|NF|PR|CA|AL|AR|DM|GW|MB|MS|TS|VR|PT|RA|SC|EP|LC|RH|IS|CO)[0-9]{6}(P[0-9])?$'))
    OR (COALESCE(NULLIF(regexp_extract(regexp_replace(_n,'[- ]',''),'(?<![A-Z0-9])((?:W81XWH|DAMD[0-9]{2}|HT[0-9]{4}|CDMRPL)[0-9]{2}[A-Z0-9]{3,11})(?![A-Z0-9])',1),''), NULLIF(regexp_extract(regexp_replace(_n,'[-_ ]',''),'^((?:W911[A-Z0-9]{2})[0-9]{2}[A-Z0-9]{3,11})$',1),''))) IS NOT NULL
  WHEN {funder} = 4320338281 THEN (regexp_replace(_n,'[-_ ]','') rlike '^W911NF[0-9]{2}[A-Z0-9]{3,9}$')
  WHEN {funder} = 4320337345 THEN (regexp_replace(_n,'[-_ ]','') rlike '^N[0-9]{5}[0-9]{2}[A-Z0-9]{3,9}$')
  WHEN {funder} = 4320338279 THEN (regexp_replace(_n,'[-_ ]','') rlike '^(FA9550|F49620|FA[0-9]{4})[0-9]{2}[A-Z0-9]{3,9}$')
  WHEN {funder} = 4320332180 THEN (regexp_replace(_n,'[-_ ]','') rlike '^(HR0011|D[0-9]{2}A[CP]|N66001|W31P4Q|FA86[0-9]{2}|FA87[0-9]{2})[0-9A-Z]{5,12}$')
  WHEN {funder} = 4320332186 THEN (regexp_replace(_n,'[-_ ]','') rlike '^HDTRA[0-9][0-9]{2}[A-Z0-9]{3,9}$')
  WHEN {funder} = 4320338280 THEN ((regexp_replace(_n,'[-_ ]','') rlike '^(W81XWH|DAMD[0-9]{2}|HT[0-9]{4})[0-9]{2}[A-Z0-9]{3,9}$' or regexp_replace(_n,'[-_ ]','') rlike '^(BC|PC|OC|KC|NF|PR|CA|AL|AR|DM|GW|MB|MS|TS|VR|PT|RA|SC|EP|LC|RH|IS|CO)[0-9]{6}(P[0-9])?$'))
  WHEN {funder} = 4320338415 THEN ((regexp_replace(_n,'[-_ ]','') rlike '^(W81XWH|DAMD[0-9]{2}|HT[0-9]{4})[0-9]{2}[A-Z0-9]{3,9}$' or regexp_replace(_n,'[-_ ]','') rlike '^(BC|PC|OC|KC|NF|PR|CA|AL|AR|DM|GW|MB|MS|TS|VR|PT|RA|SC|EP|LC|RH|IS|CO)[0-9]{6}(P[0-9])?$'))
  WHEN {funder} = 4320338478 THEN ((regexp_replace(_n,'[-_ ]','') rlike '^(W81XWH|DAMD[0-9]{2}|HT[0-9]{4})[0-9]{2}[A-Z0-9]{3,9}$' or regexp_replace(_n,'[-_ ]','') rlike '^(BC|PC|OC|KC|NF|PR|CA|AL|AR|DM|GW|MB|MS|TS|VR|PT|RA|SC|EP|LC|RH|IS|CO)[0-9]{6}(P[0-9])?$'))
  END, false)
  OR _n rlike '[0-9]{2,3}[- ][0-9]{4}[- ]?[A-Z][- ][A-Z0-9]{3,4}[- ]{1,3}[0-9]{2,3}'
  OR _n rlike '(RGPIN|RGPAS|RGPNS|DGECR|CRDPJ|RDCPJ|SAPIN|PGSD?[0-9]?)[ /=-]{1,3}[0-9]{5,6}([ -][0-9]{2,4})?'
  OR _n rlike '(RGPIN|RGPAS|RGPNS|DGECR|CRDPJ|SAPIN)[- ]?(19|20)[0-9]{2}[- ][0-9]{4,6}'
  OR _n rlike '[0-9]{6}[A-Z]?_[0-9]{6}'
  OR _n rlike '(SFB|TRR?|CRC|EXC|GRK|RTG|FOR|SPP|NFDI|KFO)[ /]?[0-9]{2,4}'
  OR _n rlike '[A-Z]{1,3}[ -]?[0-9]{1,4}/[0-9]{1,3}-[0-9]'
  OR _n rlike '[0-9]{2}[A-Z][0-9]{5}(?![0-9])'
  OR _n rlike '[0-9]{5,6}/[A-Z]/[0-9]{2}(/[A-Z])?'
  OR _n rlike '(GR|WT)[0-9]{6}(MA|MAJ|MF|AIA)?(?![0-9])'
  OR _n rlike '(?<![0-9])(19|20)[0-9]{2}/[0-9]{4,5}-[0-9](?![0-9])'
  OR _n rlike '(UIDB?|UIDP|PTDC|SFRH|CEEC(IND)?|POCI|ALT[0-9]{2}|LA/P)[/ -][A-Z0-9/. -]{3,24}[0-9]'
  OR _n rlike '(8888[0-9]|99999|23038)\\.[0-9]{6}/[0-9]{4}'
  OR _n rlike 'BEX[ :]{0,2}[0-9]{4,5}/[0-9]{2}'
  OR _n rlike '20[0-9]{2}/[0-9]{2}/[A-Z]{1,2}/[A-Z]{2,3}[0-9]{1,2}/[0-9]{5}'
  OR _n rlike '(MOP|PJT|FDN|FRN|ROG|CPG|IAP|HHP|IRR|OV[0-9])[ #-]{1,3}[0-9]{5,6}'
  OR _n rlike 'HHSN[0-9]{9,13}[A-Z]?'
  OR _n rlike 'DE-?[A-Z]{2}[0-9]{2}-?[0-9]{2}[A-Z]{2}[0-9]{4,6}'
  OR _n rlike 'ANR-?[0-9]{2}-[A-Z0-9]{2,6}-[0-9]{1,4}'
  OR _n rlike '[0-9]{2}[A-Z]{1,4}[0-9]{3,5}[A-Z](?![A-Z0-9])'
  OR _n rlike '(PID|PGC|RYC|RTI|CEX|TED|PCI|PDC|EQC|CNS|PLEC|SEV|EUR|MDM|IJC|FJC|JDC|RTC|RED)[- ]?[0-9]{4}[- .]{1,3}(?!(19|20)[0-9]{2}(?![0-9]))[0-9]{3,6}'
  OR _n rlike '(PI|DTS|AC|ICI|COV)[0-9]{2}(CIII)?[/-][0-9]{4,5}'
  OR _n rlike 'EP/[A-Z][0-9]{5,6}[A-Z0-9]?(/[0-9])?'
  OR _n rlike 'AHA[ -]?[0-9]{6,9}|[0-9]{2}(PRE|POST|SDG|GRNT|CDA|EIA|TPA|SFRN|IPA)[0-9]{6,8}'
  OR _n rlike '(?<![0-9])[0-9]{3}[- ](19|20)[0-9]{2}[- ][0-9]{4,5}(?![0-9])'
  OR _n rlike '(?<![0-9/])(?<![0-9])(19|20)[0-9]{2}-[0-9]{5}(?![0-9])'
  OR _n rlike 'PNRR[- ][A-Z]{1,4}[- ]?[A-Z0-9-]{0,10}20[0-9]{2}[- ][0-9]{6,9}'
  OR _n rlike '(?<![A-Z0-9])(ECS|PE|CN|IR)_?[0-9]{8}(?![0-9])'
  OR _n rlike '20[0-9]{2}ZD[0-9]{7}(?![0-9])'
  OR _n rlike 'CUP[ :]{0,2}[A-Z][0-9A-Z]{10,14}'
  OR _n rlike 'NNN[0-9]{2}[A-Z]{2}[0-9]{2}[A-Z](?![A-Z0-9])'
  OR _n rlike 'FA[0-9]{4}-[0-9]{2}-[0-9]-[0-9]{4}'
  OR _n rlike 'JP ?[0-9]{2}[A-Z]{2}[0-9]{7}(?![0-9])'
  OR _n rlike '(?<![A-Z0-9/])PI[0-9]{6}(?![0-9])'
  OR _n rlike '(?<![0-9])(?<![0-9]-)(?<![0-9/])(19|20)[0-9]{2}-(?!(19|20)[0-9]{2}(?![0-9]))[0-9]{4}(?![0-9])'
  OR _n rlike '[0-9]{2}-AIST[0-9]{2}-[0-9]-[0-9]{4}'
  OR _n rlike '80NSSC[0-9]{2}[A-Z][0-9]{4}'
  OR _n rlike '[A-Z]{2,6}_[0-9]{1,2}-[0-9][- ]20[0-9]{2}-[0-9]{4}'
  OR _n rlike 'N N[0-9]{3} [0-9]{4} [0-9]{2}(?![0-9])'
  OR _n rlike '436 ?[A-Z]{3} ?[0-9]{2}/[0-9]{2}/[0-9]{2}'
  OR _n rlike 'RP[A-Z]{2}[.][0-9]{2}[.][0-9]{2}[.][0-9]{2}-[0-9]{2}-[0-9]{4}/[0-9]{2}'
  OR _n rlike '(?<![0-9/.])[0-9]{2,4}/[0-9]{5}[- ]?[0-9]?(?![0-9])'
  OR _n rlike '10[.]55776/[A-Z]{0,4}[0-9]{1,6}'
  OR _n rlike '20[0-9]{2}[MT][0-9]{6}(?![0-9])'
  OR coalesce(({funder} = 4320321181 AND _n rlike '^(?!H ?2020[.]?$)[A-Z]{1,3} ?[0-9]{1,5}[.]?$')
  OR ({funder} = 4320321001 AND _n rlike '(?<![0-9A-Z])[WT][0-9]{7,10}(?![0-9])')
  OR ({funder} = 4320321001 AND _n rlike '(?<![0-9])8[0-9]{10}(?![0-9])')
  OR ({funder} = 4320334593 AND _n rlike '^(?!(19|20)[0-9]{2}[.]?$)[0-9]{4}[.]?$')
  OR ({funder} = 4320321181 AND _n rlike '^[1-3][0-9]{4}[.]?$'), false))
