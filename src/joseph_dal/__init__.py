"""joseph-dal: contract-only DAL host. Imports no provider; discovers them by entry points."""

from joseph_dal.exceptions import (
    DalHostError,
    LiveTransportRefused,
    ProviderDiscoveryError,
    RevisionVerificationError,
)
from joseph_dal.host import admit, discover_providers, locate
from joseph_dal.protocols import (
    PROVIDER_ENTRY_POINT_GROUP,
    AuthDeclaring,
    CapabilityDeclaration,
    DataProvider,
    Preflight,
    ReadPolicy,
    ReplayPolicy,
    RevisionLocator,
    Transport,
    Window,
)
from joseph_dal.publish import publish_revision
from joseph_dal.verify import AdmittedRevision, admit_revision, verify_revision

__all__ = [
    "PROVIDER_ENTRY_POINT_GROUP",
    "AdmittedRevision",
    "AuthDeclaring",
    "CapabilityDeclaration",
    "DalHostError",
    "DataProvider",
    "LiveTransportRefused",
    "Preflight",
    "ProviderDiscoveryError",
    "ReadPolicy",
    "ReplayPolicy",
    "RevisionLocator",
    "RevisionVerificationError",
    "Transport",
    "Window",
    "admit",
    "admit_revision",
    "discover_providers",
    "locate",
    "publish_revision",
    "verify_revision",
]
