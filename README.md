# tap-netsuite-rest

`tap-netsuite-rest` is a Singer tap for NetSuite.

Built with the [Meltano Tap SDK](https://sdk.meltano.com) for Singer Taps.

## Installation

- [ ] `Developer TODO:` Update the below as needed to correctly describe the install procedure. For instance, if you do not have a PyPi repo, or if you want users to directly install from your git repo, you can modify this step as appropriate.

```bash
pipx install tap-netsuite-rest
```

## Configuration

### Accepted Config Options

- [ ] `Developer TODO:` Provide a list of config options accepted by the tap.

A full list of supported settings and capabilities for this
tap is available by running:

```bash
tap-netsuite-rest --about
```

### Default stream scope

The `fix/order-createddate-schema` branch defaults to the 15 stream classes
required by tenants 1385 and 1427, including `ItemReceiptsStream` as the parent
of receipt lines. Discovery no longer initializes unrelated accounting or bill
streams such as `bill_expenses`.

No environment setting is required. A non-empty `INCLUDE_STREAMS` environment
variable still overrides the defaults using comma-separated Python class names;
`IGNORE_STREAMS` can exclude individual classes. Supplied catalogs continue to
narrow selection. This changes neither fields nor replication bookmarks.

### Transaction-line schema discovery

When metadata is unavailable, child transaction-line streams infer their schema
from lines belonging to at most 10 parent transactions of the matching type.
This avoids an unfiltered `SELECT * FROM transactionline` during discovery.
The existing 1,000-row response limit and sampled custom-field inference remain;
extraction queries and replication bookmarks are unchanged.
Table-access checks select a constant with `ROWNUM = 1`, rather than sampling
every column merely to establish access.

### Required ETL columns

The 1385/1427 streams declare nullable ETL columns in `default_fields`. These
columns survive empty samples, all-null samples, and sparse metadata; discovery
still adds other available fields. HTTP, authentication, and exhausted retry
failures remain errors, not successful empty catalogs.

The contract includes parent IDs/bookmarks and the following configured inputs:

| Consumer | Guaranteed source inputs |
| --- | --- |
| Product mapping | `displayname`, `itemid`, `vendorname`, `upccode`, `custitem4ph_do_not_order` |
| Supplier mapping/filter | `companyname`, `category`, nullable supplier terms, `custentity_main_vendor` |
| Price-level filter | `item`, `price`, `isinactive`, `pricelevel` |
| Supplier products | `item`, `vendor`, `purchaseprice`, `vendorcode`, `preferredvendor` |
| Stock/location configuration | Existing static location, cost, MOQ and lot-size schemas |
| Kits | `id`, `item`, `parentitem`, `quantity` |
| Sell orders / `pullAllOrders` | Header `status`, dates and totals; line `quantityshiprecv`, `rate`, IDs, quantity and amount |
| Buy orders / deletion statuses | Header IDs, dates, total, `status`, `otherrefnum`, `custbody_optiply_info`; line IDs, quantity, amount and `duedate` |
| Receipts | `uniquekey`, `linecreateddate`, `quantity`, `createdfrom`, `item` |
| Deletions | Existing static record-ID, record-type and deletion-date schema |

Schema declarations do not create NetSuite custom fields or invent values.
Legacy supplier terms may remain null: vendor extraction keeps its existing
wildcard rather than explicitly selecting unavailable legacy fields.
The effective product mapping uses `itemid`, not legacy `custitem_cl_sku`.
Conditional product-status fields are not injected: their absence must still
allow the ETL's `isinactive` fallback.

Rediscover before syncing with this version. An input catalog missing a declared
required column is rejected with a rediscovery error instead of silently losing
that column. Replication state, stream selection, and tenant ETLs are unchanged.

### Inventory Location Reorder Point

The `inventory_item_locations` stream exposes NetSuite's location-specific
`reorderpoint` as a nullable string. Rediscover the catalog and select this field
to include `inventoryitemlocations.reorderpoint` in the SuiteQL query. An omitted
value is not the same as `"0"`.

The replication key remains `lastquantityavailablechange`; this addition does
not guarantee extraction of reorder-point-only changes.

### Source Authentication and Authorization

- [ ] `Developer TODO:` If your tap requires special access on the source system, or any special authentication requirements, provide those here.

## Usage

You can easily run `tap-netsuite-rest` by itself or in a pipeline using [Meltano](https://meltano.com/).

### Executing the Tap Directly

```bash
tap-netsuite-rest --version
tap-netsuite-rest --help
tap-netsuite-rest --config CONFIG --discover > ./catalog.json
```

## Developer Resources

- [ ] `Developer TODO:` As a first step, scan the entire project for the text "`TODO:`" and complete any recommended steps, deleting the "TODO" references once completed.

### Initialize your Development Environment

```bash
pipx install poetry
poetry install
```

### Create and Run Tests

Create tests within the `tap_netsuite_rest/tests` subfolder and
  then run:

```bash
poetry run pytest
```

You can also test the `tap-netsuite-rest` CLI interface directly using `poetry run`:

```bash
poetry run tap-netsuite-rest --help
```

### Testing with [Meltano](https://www.meltano.com)

_**Note:** This tap will work in any Singer environment and does not require Meltano.
Examples here are for convenience and to streamline end-to-end orchestration scenarios._

Your project comes with a custom `meltano.yml` project file already created. Open the `meltano.yml` and follow any _"TODO"_ items listed in
the file.

Next, install Meltano (if you haven't already) and any needed plugins:

```bash
# Install meltano
pipx install meltano
# Initialize meltano within this directory
cd tap-netsuite-rest
meltano install
```

Now you can test and orchestrate using Meltano:

```bash
# Test invocation:
meltano invoke tap-netsuite-rest --version
# OR run a test `elt` pipeline:
meltano elt tap-netsuite-rest target-jsonl
```

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more instructions on how to use the SDK to 
develop your own taps and targets.
