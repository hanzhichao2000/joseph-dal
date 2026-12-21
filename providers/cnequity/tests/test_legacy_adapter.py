from datetime import date

import pytest
from joseph_dal_cnequity import CnequityEtfBatchProvider, CnequityProvider
from joseph_dal_cnequity.legacy_adapter import register_etf_bundle_adapter
from test_cnequity_etf import _CAPABILITY, _SYMBOL, _WINDOW, _install_source

from joseph_dal.batch import _BatchSource
from joseph_dal.coverage import CoverageCell
from joseph_dal.exceptions import RevisionVerificationError
from joseph_dal.preflight import SourceSpec, preflight
from joseph_dal.publish import publish_revision


def test_etf_adapter_pinned_read_and_publish_refusal(monkeypatch, etf_request, tmp_path):
    _install_source(monkeypatch, etf_request)
    root = tmp_path / "revision"
    record = CnequityProvider(cne_bin="native-cne", etf_bundle=etf_request).export(
        _CAPABILITY, _WINDOW, root
    )
    registration = register_etf_bundle_adapter()
    source = _BatchSource(
        registration, registration.capabilities[_CAPABILITY], "strict_local", tmp_path, tmp_path
    )
    cell = CoverageCell(_CAPABILITY, date(2030, 1, 7), _SYMBOL)
    spec = SourceSpec(source, revisions=(root,))
    with pytest.raises(ValueError, match="expected record"):
        preflight({cell}, spec, persist_manifest=False)
    with pytest.raises((ValueError, RevisionVerificationError)):
        preflight(
            {cell},
            spec,
            expected_record=record.model_copy(update={"source": "bad"}),
            persist_manifest=False,
        )
    result = preflight({cell}, spec, expected_record=record, persist_manifest=False)
    assert result.manifest["legacy_adapter"] == {"id": "cnequity-etf-parquet"}
    revision = result.revisions[0].revision
    assert list(source.iter_events_scoped(revision, _CAPABILITY, cells=frozenset({cell}))) == list(
        CnequityEtfBatchProvider.iter_events_scoped(revision, _CAPABILITY, cells=frozenset({cell}))
    )
    with pytest.raises(ValueError, match="read.only"):
        list(registration.provider().acquire(frozenset({cell}), target_dir=tmp_path))
    with pytest.raises((AttributeError, TypeError)):
        publish_revision(registration.provider(), _CAPABILITY, None, tmp_path / "forbidden")
