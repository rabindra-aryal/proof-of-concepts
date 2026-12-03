"""Automated tests for the Order Management API (run by CI on every pull request)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))

import pytest
from fastapi.testclient import TestClient
import main

client = TestClient(main.app)


@pytest.fixture(autouse=True)
def clean_store():
    main.orders_db.clear()


def create_order():
    body = {"customer_id": "CUST-001",
            "items": [{"product_id": "PART-001", "quantity": 2, "unit_price": 49.99}]}
    r = client.post("/orders", json=body)
    assert r.status_code == 201
    return r.json()["order_id"]


def cancel(order_id, reason="Customer changed mind"):
    return client.post("/cancelOrder", json={"order_id": order_id, "cancel_reason": reason})


def test_create_order_returns_201_and_total():
    r = client.post("/orders", json={"customer_id": "C1",
                                     "items": [{"product_id": "P1", "quantity": 2, "unit_price": 49.99}]})
    assert r.status_code == 201
    assert r.json()["status"] == "PENDING"
    assert r.json()["total_amount"] == 99.98


def test_cancel_order_succeeds():
    oid = create_order()
    r = cancel(oid)
    assert r.status_code == 200
    assert r.json()["status"] == "CANCELLED"
    assert r.json()["cancel_reason"] == "Customer changed mind"


def test_cancel_twice_returns_409():
    oid = create_order()
    cancel(oid)
    assert cancel(oid).status_code == 409


def test_cancel_after_point_of_no_return_returns_409():
    oid = create_order()
    client.patch(f"/orders/{oid}", json={"status": "PROCESSING"})
    assert cancel(oid).status_code == 409


def test_patch_cannot_cancel():
    oid = create_order()
    r = client.patch(f"/orders/{oid}", json={"status": "CANCELLED"})
    assert r.status_code == 400


def test_cancel_unknown_order_returns_404():
    assert cancel("ORD-DOESNOTEXIST").status_code == 404


def test_cancel_with_empty_reason_returns_422():
    oid = create_order()
    assert cancel(oid, reason="").status_code == 422


def test_delete_route_is_gone():
    oid = create_order()
    assert client.delete(f"/orders/{oid}").status_code == 405
