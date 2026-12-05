"""Serialize A's completed reading judgments; no automated semantic grading."""
from pathlib import Path
import hashlib,json
REPO=Path('/home/python/Quote')
pack=REPO/'data/QuoteBak/company-profile-6gv-inspect-20261205/300413-terminal.json'
d=json.loads(pack.read_text())
assert len(d['facts'])==77
duplicates={
 'PS-N1':{'aliases':['RM-N1','RM-N2','RM-N3'],'reason':'The same membership/advertising/operator roles, channels and consideration are fully repeated by those fuller current earning statements.'},
 'SM-N1':{'aliases':['SM-F2'],'reason':'The same revenue categories and their ranking are already contained in the segment breakdown.'},
 'OI-N1':{'aliases':['SC-P1'],'reason':'The same upstream/content/platform/downstream ecosystem appears in the fuller source-native integrated-business statement.'},
 'SC-D1':{'aliases':['RM-N1','RM-N2','RM-N3','RM-N5'],'reason':'Same subscribers, advertisers, telecom/cable operators and goods buyers as in those actual earning-role statements.'},
 'rev-001':{'aliases':['SM-F2'],'reason':'Supplement repeats the same disclosed industry/product revenue categories.'},
 'rev-002':{'aliases':['RM-N7'],'reason':'Same general point/time/progress policy and cost-compensation exception. Its generic financial-service category is a policy description, not evidence of an additional actual main segment.'}}
uncertain={'MC-F2':'The source itself says 不适用 for the major business/product/service-change disclosure; retain that reported state without forcing the parenthetical broader negative into a separately confirmed absence of events.'}
ids=[f['fact_id'] for f in d['facts']]
assert set(duplicates)|set(uncertain)<=set(ids)
result={'instrument_id':'300413.SZ','author':'A independent source review',
 'layer':'terminal complete automatic chain including its one model-directed enrichment; before independent protection',
 'latest_reading_work_id':d['latest_reading_work_id'],'inspection_pack_sha256':hashlib.sha256(pack.read_bytes()).hexdigest(),
 'core':{'C1':True,'C2':True,'C3':True,'supporting_ids':['BS-N4','PS-N2','PS-N3','RM-N1','RM-N2','RM-N3','RM-N4','RM-N5','RM-N6','SM-F2'],
  'assessment':'All three main businesses and their products/clients/consideration are substantive: membership fees, advertising, operator sharing; content/copyright/artist/IP services; ecommerce goods sales. Financial investments are explicitly separate, not substituted for the main earning roles.'},
 'current_records_audited':77,'supported_current_records':[i for i in ids if i not in uncertain],
 'incorrect_current_records':[],'uncertain_current_records':uncertain,'duplicates':duplicates,
 'unique_objects_audited':71,'supported_unique_objects':70,'uncertain_unique_objects':1,'incorrect_unique_objects':0,
 'all_current_population_read':True,'all_current_major_numbers_and_high_risk_read':True,
 'source_checks':{
  'actors':'p5 directly defines the issuer, full/controlled subsidiaries and ultimate controller; p150 explains Happy Sunshine spanning two reportable segments. Platform/subsidiary111.72亿元 is not relabelled as the101.261亿元 internet-video segment or issuer total.',
  'main_business_and_features':'p9-13 support the three main businesses and actual payment roles, license/delivery channels, joint Hunan-TV content context, AIGC center/platform/agent, overseas focus and IP merchandise. Marketing uniqueness/profitability statements remain report self-descriptions at this period, not external market-wide guarantees.',
  'revenues':'p13/14/127 support13813480305.41元 total, three main segment amounts/shares and the distinct accounting主营13790508499.09元/其他22971806.32元 view. Region views are separate. p12/13 support広告38.31亿元/会员46.46亿元/运营商16.49亿元; p22 supports Happy Sunshine1117223.35万元/108994.75万元. No view is summed with another.',
  'scope_and_normalization':'p11/66/68/155 support归母12.27亿元, total331.72亿元 and the corresponding33171867484.43元, ROE5.36%/EPS0.66元. Different source scopes and rounding are retained; the platform aggregate and subsidiary figures are not economically deduplicated just for near-equal amounts.',
  'costs_and_concentration':'p14-17 support costs10623649547.25元, margin23.09%, segment cost/margin and inputs;研发投入383851716.54元 differs from费用284096872.63元, includes资本化99754843.91元;878人员/19.84%. p15/16 support customer/supplier totals, related-party shares and anonymous ranks; trade tables remain separate from all-company top-five totals.',
  'audience_and_gmv':'p12/13 support28.12% in the joint TV/platform context, QM移动MAU2.68亿/4.88%,7560万 members and小芒GMV186亿元 with首次年度盈利/近3000stores/80cities. GMV is not company revenue and 3亿 international downloads are not incorrectly substituted for active or paid users.',
  'earning_policies':'p97-99 clearly distinguish daily memberships, advertisement settlement, operator settlement, copyright licensing, goods delivery/return period, artist performances/filming/endorsement, shared-copyright distributions and no-copyright investment income. Generic policy classes do not prove a new primary business.',
  'future_and_financial':'p129 contract remaining obligations1433350727.64元 with2026/2027/later expected portions are not current-year realized income. p18/20-22/155 support251467222.41元 investment income and410301614.30元 fair-value gains, equity investment in Zhangjiajie and the company stated recurring classification; p18 separately says sustainability 否. Classification is not a sustainable-return guarantee.',
  'changes_and_cash':'p15 supports consolidation additions/removal; p102 reported accounting-change applicability retained. p17/18 support negative finance cost and cash-flow amounts/signs/reasons, including4799.83%,63.41% and-38.12% as disclosed, without flipping negative-base percentages by an invented formula.',
  'associated_transactions':'p146-147 support rev-003 as the names of items in related-party purchases AND sales. The list is not asserted to consist entirely of revenue or attributed to an unnamed new customer.'},
 'disclosure_state_limits':{'MC-F2':uncertain['MC-F2'],'MC-F3':'Use only the reported applicability of the listed accounting-policy/estimate/first-adoption items, not a guarantee that no accounting estimate ever changes.'},
 'preserved_existing_limits':'Joint TV/platform audience scope and other model-applied metric/subject limits remain. Correct source-native uncertainty is not counted as an error. Unshown historical/quarantined objects are not scored correct.',
 'formal_acceptance':'not a formal20 result and not proof of the full report beyond the inspected material',
 'research_assessment':'Main profile is complete and source-supported; optional detail and the stated disclosure/normalization/scope limits remain.'}
out=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205/execution/audits/300413.SZ.json'
with out.open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
print('A audited77 current records,71 economic objects, one conservative disclosure-state uncertainty')
