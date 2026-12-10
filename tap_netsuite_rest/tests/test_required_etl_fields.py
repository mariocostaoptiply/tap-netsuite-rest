"""Required source columns for the 1385/1427 ETLs and effective tenant config."""
import json
from unittest.mock import patch

import pytest
import requests
from hotglue_singer_sdk.exceptions import FatalAPIError
from jsonschema import validate

from tap_netsuite_rest.streams import (
    ItemStream,
    ItemVendorStream,
    ItemVendorsFullSyncStream,
    ItemPriceStream,
    ItemReceiptsStream,
    ItemReceiptLinesStream,
    PurchaseOrdersStream,
    PurchaseOrderLinesStream,
    SalesOrdersStream,
    SalesOrderLinesStream,
    VendorStream,
    kitItemMemberStream,
)
from tap_netsuite_rest.tap import TapNetSuite

CONFIG = {
    "ns_account": "example",
    "ns_consumer_key": "test",
    "ns_consumer_secret": "test",
    "ns_token_key": "test",
    "ns_token_secret": "test",
    "start_date": "2026-01-01T00:00:00Z",
    "remove_unauthorized_streams": False,
}
REQUIRED = {
    "item": {
        "id", "lastmodifieddate", "fullname", "displayname", "vendorname",
        "itemid", "upccode", "itemtype", "isinactive", "createddate",
        "custitem4ph_do_not_order",
    },
    "inventory_item_locations": {
        "item", "location", "quantityavailable", "fixedlotmultiple", "leadtime",
        "minimumorderquantity", "averagecostmli", "lastquantityavailablechange",
    },
    "item_location_configurations": {
        "id", "item", "location", "lastmodifieddate",
        "custrecord_optiply_moq", "custrecord_optiply_fixed_lot_multiple",
    },
    "item_prices": {"item", "price", "isinactive", "pricelevel"},
    "vendor": {
        "id", "lastmodifieddate", "companyname", "category",
        "custentity_reorder_period", "custentity_cl_lead_time",
        "custentity_cl_shipping_amount", "custentity_main_vendor",
    },
    "item_vendors": {"item", "vendor", "purchaseprice", "vendorcode", "preferredvendor"},
    "item_vendors_full_sync": {"item", "vendor", "purchaseprice", "vendorcode", "preferredvendor"},
    "kit_item_members": {"id", "item", "parentitem", "quantity"},
    "deleted_records": {"recordid", "recordtypeid", "scriptid", "deleteddate"},
    "sales_orders": {"id", "lastmodifieddate", "foreigntotal", "createddate", "closedate", "tranid", "status"},
    "sales_order_lines": {"transaction", "uniquekey", "item", "quantity", "netamount", "quantityshiprecv", "rate"},
    "purchase_orders": {
        "id", "createddate", "foreigntotal", "entity", "duedate", "status",
        "lastmodifieddate", "otherrefnum", "custbody_optiply_info",
    },
    "purchase_order_lines": {"transaction", "uniquekey", "item", "quantity", "netamount", "duedate"},
    "item_receipts": {"id", "lastmodifieddate", "createdfrom", "trandate", "tranid"},
    "item_receipt_lines": {"transaction", "uniquekey", "linecreateddate", "quantity", "createdfrom", "item"},
}


def response(body, status=200):
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps(body).encode()
    return result


def discovery_response(mode):
    def send(request, **kwargs):
        if request.method == "GET":
            if mode == "metadata":
                return response({"properties": {"extension_field": {"type": "string"}}})
            return response({}, 404)
        assert request.method == "POST"
        return response({"items": [] if mode == "empty" else [{"extension_field": "extension", "nullable_field": None}]})
    return send


@pytest.fixture(autouse=True)
def offline():
    with patch("requests.sessions.Session.send", side_effect=AssertionError("Unexpected HTTP")), \
            patch("backoff._sync.time.sleep"):
        yield


@pytest.mark.parametrize("mode", ["empty", "nulls", "metadata"])
def test_discovery_keeps_etl_cmap_and_config_columns(mode, capsys):
    with patch("requests.sessions.Session.send", side_effect=discovery_response(mode)):
        catalog = json.loads(TapNetSuite(config=CONFIG).run_discovery())
    schemas = {stream["stream"]: stream["schema"] for stream in catalog["streams"]}
    assert schemas.keys() == REQUIRED.keys()
    for name, required in REQUIRED.items():
        properties = schemas[name]["properties"]
        assert required <= properties.keys(), name
        for field in required:
            assert "null" in properties[field]["type"], (name, field)
        validate({field: None for field in required}, schemas[name])
    if mode != "empty":
        assert "extension_field" in schemas["item"]["properties"]
    assert "custitem_cl_sku" not in schemas["item"]["properties"]
    assert "custitem_cl_item_status" not in schemas["item"]["properties"]
    capsys.readouterr()


@pytest.mark.parametrize("stream_type,missing", [
    (ItemStream, "custitem4ph_do_not_order"),
    (ItemPriceStream, "pricelevel"),
    (VendorStream, "category"),
    (ItemVendorStream, "purchaseprice"),
    (ItemVendorsFullSyncStream, "vendorcode"),
    (kitItemMemberStream, "parentitem"),
    (ItemReceiptsStream, "id"),
    (ItemReceiptLinesStream, "uniquekey"),
    (PurchaseOrdersStream, "status"),
    (PurchaseOrderLinesStream, "duedate"),
    (SalesOrdersStream, "status"),
    (SalesOrderLinesStream, "quantityshiprecv"),
])
def test_old_catalog_cannot_silently_drop_required_field(stream_type, missing):
    with patch("requests.sessions.Session.send", side_effect=discovery_response("empty")):
        schema = stream_type(TapNetSuite(config=CONFIG)).schema
    del schema["properties"][missing]
    catalog = {"streams": [{
        "stream": stream_type.name,
        "tap_stream_id": stream_type.name,
        "schema": schema,
        "key_properties": [],
        "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}],
    }]}
    with pytest.raises(FatalAPIError, match=f"missing {missing}.*rediscovery"):
        stream_type(TapNetSuite(config=CONFIG, catalog=catalog))


def test_supplier_mapping_placeholders_do_not_become_invalid_sql_columns():
    with patch("requests.sessions.Session.send", side_effect=discovery_response("metadata")):
        stream = VendorStream(TapNetSuite(config=CONFIG))
    query = stream.prepare_request_payload(None, None)["q"]
    assert "v.*" in query
    for field in ["custentity_reorder_period", "custentity_cl_lead_time", "custentity_cl_shipping_amount", "custentity_main_vendor"]:
        assert field in stream.schema["properties"]
        assert field not in query


def test_product_cmap_inputs_survive_extraction_with_sparse_metadata():
    with patch("requests.sessions.Session.send", side_effect=discovery_response("metadata")):
        stream = ItemStream(TapNetSuite(config=CONFIG))
    source_row = {
        "id": "101", "lastmodifieddate": "2026-01-02T00:00:00.000Z",
        "displayname": "Synthetic part", "itemid": "000SKU",
        "custitem4ph_do_not_order": "F",
    }
    with patch("requests.sessions.Session.send", return_value=response({
        "items": [source_row], "hasMore": False, "offset": 0, "totalResults": 1,
    })):
        rows = list(stream.request_records(None))
    assert len(rows) == 1
    assert rows[0]["displayname"] == "Synthetic part"
    assert rows[0]["itemid"] == "000SKU"
    assert rows[0]["custitem4ph_do_not_order"] is False


def test_defaults_do_not_hide_failed_schema_requests():
    with patch("requests.sessions.Session.send", side_effect=[response({}, 404), response({}, 403)]):
        with pytest.raises(FatalAPIError):
            kitItemMemberStream(TapNetSuite(config=CONFIG))


def test_defaults_preserve_identifier_precision_and_nullable_values():
    with patch("requests.sessions.Session.send", side_effect=discovery_response("empty")):
        stream = ItemVendorStream(TapNetSuite(config=CONFIG))
    row = stream.post_process({"item": "9007199254740993", "vendor": "000123", "purchaseprice": None, "preferredvendor": "F"}, None)
    assert row == {"item": "9007199254740993", "vendor": "000123", "purchaseprice": None, "preferredvendor": False}
    validate(row, stream.schema)
