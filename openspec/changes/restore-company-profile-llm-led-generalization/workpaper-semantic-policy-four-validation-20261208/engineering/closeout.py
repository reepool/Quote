"""HI terminal-only original-owner delivery and delta evidence; never a task runner."""
from __future__ import annotations
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tarfile

REPO=Path("/home/python/Quote")
CHANGE=REPO/"openspec/changes/restore-company-profile-llm-led-generalization"
HERE=Path(__file__).resolve().parents[1]
ROOT=REPO/"data/QuoteBak/company-profile-6hc-b2-6hi-seal-U9wvXDmh"
ORDER=("002797.SZ","603197.SH","600919.SH","000090.SZ")
NS="company_profile_common_core.v1"
def read(p):return json.loads(p.read_text())
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def save(p,d):
    p.parent.mkdir(parents=True,exist_ok=True)
    with p.open("x") as f:json.dump(d,f,ensure_ascii=False,indent=2)
def offline(event,args):
    if event in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.posix_spawn","sqlite3.connect"}:
        raise PermissionError("HI closeout is local original-owner reads/writes only")
sys.addaudithook(offline)
seal=read(ROOT/"seal.json")
group=read(ROOT/"group-terminal.json")
host=Path(seal["host_root"])
assert group["state"]=="terminal" and not group["in_flight"] and not group["undispatched"]
assert read(host/"group/terminal.json")["result"]=="normal"
assert all(x["host_terminal"]["result"]=="normal" for x in group["results"])
output=HERE/"delivery"
existing_delivery=output.exists()
helper_path=ROOT/"app/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/engineering/live_operator.py"
spec=importlib.util.spec_from_file_location("hi_terminal_original_bootstrap",helper_path)
helper=importlib.util.module_from_spec(spec);spec.loader.exec_module(helper)
helper.bootstrap(ROOT/"app",output)
from research.company_profile.runtime import CompanyProfileResearchWriter
from research.company_profile.reads import CompanyProfileReadService
writer=CompanyProfileResearchWriter(output)
source_files={};expected={}
for code in ORDER:
    original=ROOT/"companies"/code/"output"
    reader=CompanyProfileReadService(original)
    expected[code]=reader.research_profile(code)
    records=reader._validated_snapshot()[0]
    for record in records:
        assert record.report.instrument_id==code
        p=original/NS/(record.work_id+".json")
        source_files[str(p)]=sha(p)
        target=output/NS/(record.work_id+".json") if existing_delivery else writer.persist(record)
        assert sha(target)==source_files[str(p)]
reader=CompanyProfileReadService(output)
export=reader.query(ORDER) if existing_delivery else reader.export(ORDER,export_directory=output/"export")
assert reader.query(ORDER)["profiles"]==export["profiles"]==CompanyProfileReadService(output).query(ORDER)["profiles"]
assert {c:reader.research_profile(c) for c in ORDER}==expected
assert {p["instrument_id"]:p for p in read(output/"export/annual_profiles.json")["profiles"]}==expected
manifest=dict(state="isolated_research_only",stocks=list(ORDER),
    source_files=source_files,records=len(source_files),query_export_fresh_annual_equal=True,
    main_writes=0,model_calls=0,all_four_flows_complete=False,
    original_terminal_outcomes={x["instrument_id"]:x["success"] for x in group["results"]},
    original_scores_unchanged=True)
if existing_delivery:
    assert read(output/"delivery-manifest.json")==manifest
else:save(output/"delivery-manifest.json",manifest)

# Restore by exact bytes from existing parents, not a second whole app/native set.
parent_specs=(
 ("workpaper-hosted-prospective20-20261207/execution/original-evidence-index.json","files"),
 ("workpaper-conditional-cohort-execution-20261208/execution/original-evidence-index.json","original_sources"),
 ("workpaper-original-eleven-research-delivery-20261208/execution/original-evidence-index.json","files"))
by_hash={};parents=[]
for index_rel,key in parent_specs:
    idx=read(CHANGE/index_rel)
    bundle=Path(idx["archive"])
    if not bundle.is_absolute():bundle=(CHANGE/index_rel).parent/bundle
    assert sha(bundle)==idx["sha256"]
    parents.append(dict(archive=str(bundle),sha256=idx["sha256"]))
    for row in idx[key]:
        by_hash[row["sha256"]]=dict(archive=str(bundle),member=row["path"],sha256=row["sha256"])
    for ref in idx.get("inherited_originals",{}).values():by_hash.setdefault(ref["sha256"],ref)
files={};inherited={}
def add(name,p,dedup=True):
    assert p.is_file() and not p.is_symlink()
    assert p.suffix not in {".db",".pdf",".log"}
    digest=sha(p)
    if dedup and digest in by_hash:inherited[name]=by_hash[digest]
    else:files[name]=p
for name,digest in seal["files"].items():
    p=ROOT/"app"/name
    assert sha(p)==digest
    add("app/"+name,p)
for code,pin in seal["native"].items():
    p=Path(pin["artifact_path"])
    if p.is_relative_to(ROOT):
        assert sha(p)==pin["artifact_sha256"] and sha(p) in by_hash
        inherited["runtime/"+str(p.relative_to(ROOT))]=by_hash[sha(p)]
for name in ("seal.json","approval.json","a-final-freeze.json","inspection.json",
             "group-start.json","status.json","group-terminal.json"):
    add("runtime/"+name,ROOT/name)
for folder in ("planned","admissions"):
    for p in (ROOT/folder).glob("*.json"):add("runtime/"+str(p.relative_to(ROOT)),p)
for code in ORDER:
    base=ROOT/"companies"/code
    for p in base.glob("*.json"):add("runtime/"+str(p.relative_to(ROOT)),p)
    for p in (base/"checkpoints/executions").rglob("*.json"):
        if "receipts" in p.parts:
            d=read(p)
            assert "headers" not in d and "headers" not in d.get("request",{})
        add("runtime/"+str(p.relative_to(ROOT)),p)
    for p in (base/"output"/NS).glob("*.json"):add("runtime/"+str(p.relative_to(ROOT)),p)
for code in ("group",*ORDER):
    for name in ("run.json","submission.json","started.json","terminal.json","command.json"):
        add("host/"+code+"/"+name,host/code/name)
    for p in (host/code).glob("*stop*.json"):add("host/"+code+"/"+p.name,p)
add("operator/closeout.py",Path(__file__))
entries=[dict(path=n,sha256=sha(p),bytes=p.stat().st_size) for n,p in sorted(files.items())]
dest=HERE/"execution";dest.mkdir(parents=True,exist_ok=True)
bundle=dest/"original-execution-overlay.tar.gz"
assert not bundle.exists()
with tarfile.open(bundle,"x:gz") as tar:
    for row in entries:tar.add(files[row["path"]],arcname=row["path"],recursive=False)
with tarfile.open(bundle,"r:gz") as tar:
    for row in entries:
        assert hashlib.sha256(tar.extractfile(row["path"]).read()).hexdigest()==row["sha256"]
        assert sha(files[row["path"]])==row["sha256"]
assert all(sha(Path(p))==h for p,h in source_files.items())
save(dest/"original-evidence-index.json",dict(archive=str(bundle),sha256=sha(bundle),files=entries,
    inherited_originals=inherited,source_parents=parents,native_pins=seal["native"],
    source_bindings=seal["source_bindings"],original_frozen_files=seal["files"],
    receipt_count=sum("/receipts/" in e["path"] for e in entries),
    omissions="No fullDB/PDF/log/native/app duplicates; originals/unknowns unchanged. Cold working-tree repair is not this executed frozen version.",
    cleanup_performed=False))
print(json.dumps(dict(delivered=len(expected),records=len(source_files),
    current_objects=sum(len([f for f in p["facts"] if f.get("fact") and f["state"]!="superseded"]) for p in expected.values()),
    archive=str(bundle),sha256=sha(bundle),new_files=len(entries),inherited=len(inherited),
    main_writes=0,model_calls=0),ensure_ascii=False))
