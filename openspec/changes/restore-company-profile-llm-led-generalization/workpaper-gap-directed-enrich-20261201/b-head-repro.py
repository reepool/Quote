"""Reproduce one old query-ID assertion with only this task's four owners at HEAD."""
import argparse
import importlib.abc
import importlib.util
from pathlib import Path
import sys

parser = argparse.ArgumentParser()
parser.add_argument('--private-root', type=Path, required=True)
args = parser.parse_args()
private = args.private_root.resolve()
assert private.parent == Path('/home/python/Quote/data/QuoteBak')
assert private.name.startswith('company-profile-6gi-b-')
baseline = private / 'baseline/research/company_profile'
names = {'workpaper', 'workpaper_enrichment', 'reads', 'annual_render'}


class HeadOwners(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        name = fullname.removeprefix('research.company_profile.')
        if fullname.startswith('research.company_profile.') and name in names:
            return importlib.util.spec_from_file_location(fullname, baseline / (name + '.py'))
        return None


sys.meta_path.insert(0, HeadOwners())
sys.path.insert(0, '/home/python/Quote')
import pytest

code = pytest.main([
    'tests/unit/test_research/test_company_profile_enrichment.py::test_original_task_service_two_supplemental_reads_keep_base_and_target_only_stock',
    '-q', '--tb=short', '--basetemp=' + str(private / 'pytest-head'), '-o',
    'cache_dir=' + str(private / 'cache-head'), '--junitxml=' + str(private / 'baseline.xml')])
for name in names:
    module = sys.modules.get('research.company_profile.' + name)
    if module is not None:
        assert Path(module.__file__).resolve() == baseline / (name + '.py')
raise SystemExit(code)
