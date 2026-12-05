"""Serialize A's completed bank source judgments, not a field-presence scorer."""
from pathlib import Path
import hashlib,json
REPO=Path('/home/python/Quote')
pack=REPO/'data/QuoteBak/company-profile-6gv-inspect-20261205/002936-terminal.json'
d=json.loads(pack.read_text())
assert len(d['facts'])==36
duplicates={
 'OI-N001':{'aliases':['review-add:F10'],'reason':'The same earning-asset/funding-liability classes are fully contained in the corrected net-interest mechanism.'},
 'CC-F004':{'aliases':['PS-F005'],'reason':'Same year-end microenterprise borrowing customers78680 and increase8684, already in the fuller business-scale statement.'},
 'CC-N001':{'aliases':['BS-N001','OD-N001'],'reason':'Same local/customer positioning and four-housekeeper retail service framework, without another transaction or financial measure.'},
 'MC-F001':{'aliases':['SM-F001','RM-F005'],'reason':'Same asset/deposit/loan growth and annual revenue/net-profit growth already included in those full statements.'}}
ids=[f['fact_id'] for f in d['facts']]
assert set(duplicates)<=set(ids)
r={'instrument_id':'002936.SZ','author':'A independent source review',
 'layer':'terminal complete automatic source-reviewed chain before independent protection',
 'latest_reading_work_id':d['latest_reading_work_id'],'inspection_pack_sha256':hashlib.sha256(pack.read_bytes()).hexdigest(),
 'core':{'C1':True,'C2':True,'C3':True,'supporting_ids':['BS-N002','PS-N001','PS-N002','PS-N003','review-add:F10','RM-F002','RM-N001','SM-F005'],
 'assessment':'Company/retail/financial-market services and actual lending, funding, proprietary financial investment plus client services are clear. Corrected F10 explains interest earned less funding costs; fees/noninterest and investment/fair-value income categories remain distinct. Fund-market revenue30.67% is not represented as all client commissions. Detailed individual fee contracts are optional, not a new core prerequisite.'},
 'current_records_audited':36,'supported_current_records':ids,'incorrect_current_records':[],
 'uncertain_current_records':[],'duplicates':duplicates,'unique_objects_audited':32,
 'supported_unique_objects':32,'incorrect_unique_objects':0,'uncertain_unique_objects':0,
 'all_current_population_read':True,'all_current_major_numbers_and_high_risk_read':True,
 'source_checks':{
  'business':'p15 explicitly states bank positioning, company/retail products and own funds/securities investments plus client market services. p36 segments support公司7085839/54.84%,零售1720588/13.32%,资金3962865/30.67%,其他151853/1.18% in人民币千元; not a second additive split on top of interest/noninterest.',
  'net_interest_and_scope':'p17-21 support revenue12921145千元,净利润1908896千元,归母1895005千元 and their annual changes; net interest10864110千元/84.08% comes from gross interest23704763 less interest expense12840653. All twelve component amounts in F10 match p18 2025 interest columns, not average balance or prior-year columns. p20 group lease interest19.08亿元/12.79% decline is explicitly distinguished from p39 subsidiary营业收入13.29亿元; subsidiary354.89亿元 assets/336.53亿元 leases/2.09亿元 profit are separately attributed.',
  'assets_funding':'p15/24/28/29 support assets7436.74亿元,liabilities6868.23亿元,deposit principal4630.75亿元 and loans4102.64亿元. The474947222千元 deposit liability includes11872281千元 accrued interest beyond463074941千元 principal; values are not forced equal.',
  'scope_slices':'p43 company lending3132.50亿元 explicitly includes advances/forfaiting/bill discounts, distinct from p26 company-loan principal2805.00亿元 and4.30% growth. p47 investment-product scope2350.41亿元 is retained rather than forced equal to the different balance-sheet2358.94亿元 investment line. Current/average and principal/carrying scopes are preserved.',
  'company_retail_products':'p43 supports21 syndications/60.56亿元,28 bonds/86.53亿元 underwriting,45 matches/111.40亿元,138 credit-bond investments/174.40亿元; these are activity/funding scale, not operating revenue. p44-46 support technology loans332.37亿元/25.57%, retail deposits2718.47亿元/24.60%, retail loans970.14亿元/6.66%, wealth AUM572.52亿元/11.57%, microloans573.26亿元/6.78%,78680 clients/+8684, and actual代理财富中收5684.56万元/+86.11%. AUM and intermediary income are separate.',
  'market_inputs':'p47 supports1816.39亿元 bonds and534.02亿元 other specified products and their own changes; the financial-market investment role is not converted into an unproven named customer or manufacturing input.',
  'drivers_changes':'p19 supports net spread1.54% and yield1.61%, declines0.09/0.11百分点 with interest-rate/mortgage/LPR causes. p7/8 supports technology/micro/digital loans, retail transition and quality metrics1.71% NPL/-0.08百分点,185.81% coverage/+2.82百分点. p41 expressly says no major subsidiary/associate/joint-venture acquisitions or disposals; unlike a bare applicability box, the negative is explicit.',
  'actors_channels':'p15 defines issuer history and positioning; p47 gives14 branches/167 subbranches/1special institution/192 self-service sites. Existing unclear labels remain, without treating the faithful issuer/channel narrative as a false group total. p39 subsidiary listed business scope is retained as the report introduction, not evidence every licensed activity produced current-year revenue.'},
 'normalization_and_limits':'Preserve人民币千元/亿元/万元, exact principal/carrying/average scope, and actual model-applied subject/metric limits. Do not sum incompatible segment and income-category views or infer blank/default values. Bank-specific optional supply-chain detail is not required.',
 'model_effect':'One actual consolidated repair F10 makes the gross/net mechanism explicit and separates group lease interest from subsidiary revenue; its own final accepted it. Other existing legitimate content remains.',
 'formal_acceptance':'current company source census only, not a formal20 score or claim of all-report completeness',
 'research_assessment':'Three main questions answered and current audited source-supported content usable within its reported scopes.'}
out=REPO/'openspec/changes/restore-company-profile-llm-led-generalization/workpaper-repair-and-remaining-delivery-20261205/execution/audits/002936.SZ.json'
with out.open('x') as f:json.dump(r,f,ensure_ascii=False,indent=2);f.write('\n')
print('A audited36 current records,32 economic objects; source-supported within disclosed scopes')
