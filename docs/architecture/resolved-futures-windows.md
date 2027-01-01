# Resolved futures windows

A trusted in-process owner keeps the actual Universe result for each effective
day, the decoded price bars retained from admission, the price market and mapping, the expected price
cutoff, and scoped price revisions with identities retained from admission. The
owner binds these before the window consumer receives inputs. The binding keeps
object identity and a value snapshot, and checks revision identities and physical
scope against the independent expected identities. The consumer rejects a
replaced or changed result, market, mapping, price cutoff or bound revision.
The owner must establish that the decoded prices actually came from the admitted
revisions before binding; scoped identities alone do not authenticate arbitrary
rows; if it cannot, the owner must refuse the binding. The adapter does not
fetch, replay, rerank or infer calendar adjacency.

The consumer checks selection and price clocks independently and reuses listing
and direct previous-close calculations. Selected prices expose only their six
validated price and volume fields; roll bars expose only validated close and
volume. Unselected bars and other fields are not returned. A selected contract
must have been listed on the observation session; an unselected new listing need
not be. Null selections and data errors cannot produce a continuous window.

This is not a public API or a persisted proof. A process that lets an untrusted
caller replace the owner's binding or supply its expected identities has no
protection from that caller; a receipt alone does not contain the winner. Calendar
and admission authority, price and decision cutoffs, and old-leg and execution
obligations remain with the caller. Price visibility may be later than selection.
Independent observation-day ranking has been removed. A cross-process
boundary needs a separately agreed contract and verification mechanism.

## Prepared admission composition

The private owner can use `_admit_and_capture` to perform the admission and
capture without exposing an intervening use. If handed an existing admission,
it must capture immediately on receipt. The prepared context includes the validated catalog, the exact physical revision allocation and an
immutable, type-sensitive seal of all prepared facts. This capture occurs before
selection and before any later use of the cached facts. The private window entry
accepts retained observation and price contexts, original results and snapshots.
It checks the catalog, allocation and facts against their admission-time seals
before constructing and binding the market. A changed cached fact is rejected;
returned copies of facts and observations do not change the cached group.
Neither copying nor checking the prepared group performs another provider read.
Catalog capture is one local admitted read.

For each result, the entry derives its exact observation cells from the captured
O catalog using listing at O and maturity at D, the same pre-filter scope used
by Universe. It compares the full resulting revision identity set and catalog
identity with the receipt; it does not use subset matching. Thus a revision
containing only an O contract expiring before D is not incorrectly required,
while a revision shared with an eligible contract remains required. Unknown
listing forms, unprepared facts, ambiguous allocations and unsupported identity
forms fail closed. Min-days, ranking, execution and expiry policies are unchanged.

The trusted owner retains the capture and binds it to the original result for
its lifetime. A capture taken after a mutation cannot prove the earlier value,
and replacing the whole trusted owner context remains outside this in-process
boundary. These checks are not cross-process authentication and do not establish
real-market source truth, authoritative calendar or clocks, F execution or
old-leg obligations. Raw windows retain the same selected contracts and omit price adjustments.

## Fixed physical scope

For one session and one product, capture requires the entire active catalog
and exactly its physical daily cells in the admitted window. A product key
cannot stand in for those physical cells. Each cell must have a unique
revision assignment and all daily cells must share a source. Capture
prepares the physical group from the admitted window. It checks the event
time along with the values and identities on subsequent in-memory reads.
The owner supplies the captured group through `_selection_inputs`, retains
the original decision and uses a separate capture for pricing. Keep the
authorized cutoffs. Never infer completeness from filtered events alone.
