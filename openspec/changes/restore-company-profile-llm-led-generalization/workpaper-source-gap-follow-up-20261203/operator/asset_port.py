from copy import deepcopy
from pathlib import Path

class FrozenAssets:
    """Three public immutable observations; shared catalog was queried offline once."""

    def get_effective_asset(self, instrument_id, **kwargs):
        assert kwargs.get('fiscal_year', 2025) == 2025
        assert kwargs.get('knowledge_cutoff', '2026-11-25') == '2026-11-25'
        return deepcopy(read(ROOT / 'b-assets.json').get(instrument_id))

    def exact_observation_handle(self, request, *, authorized):
        assert authorized and not request.allow_network
        asset = read(ROOT / 'b-assets.json')[request.instrument_id]
        assert all(str(getattr(request, key)) == str(asset[key]) for key in (
            'source', 'source_announcement_id', 'attachment_id', 'observation_version'))
        assert request.expected_content_hash == asset['content_hash']
        path = Path(asset['archive_path'])
        assert sha(path) == asset['content_hash']
        return {'path': path, 'file_handle': path.open('rb'),
                'content_length': path.stat().st_size, 'content_hash': asset['content_hash']}
