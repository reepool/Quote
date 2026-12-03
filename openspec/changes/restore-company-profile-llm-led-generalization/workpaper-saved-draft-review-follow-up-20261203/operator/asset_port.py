"""Read-only port for the single frozen public Guohai annual report."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent


class FrozenAssets:
    def get_effective_asset(self, instrument_id, **kwargs):
        assert instrument_id == '000750.SZ'
        assert kwargs.get('fiscal_year', 2025) == 2025
        assert kwargs.get('knowledge_cutoff', '2026-11-25') == '2026-11-25'
        return deepcopy(json.loads((ROOT / 'asset.json').read_text()))

    def exact_observation_handle(self, request, *, authorized):
        assert authorized and not request.allow_network
        asset = self.get_effective_asset(request.instrument_id)
        assert all(str(getattr(request, key)) == str(asset[key]) for key in (
            'source', 'source_announcement_id', 'attachment_id', 'observation_version'))
        path = Path(asset['archive_path'])
        assert request.expected_content_hash == asset['content_hash'] == hashlib.sha256(path.read_bytes()).hexdigest()
        return {'path': path, 'file_handle': path.open('rb'),
                'content_length': path.stat().st_size, 'content_hash': asset['content_hash']}
