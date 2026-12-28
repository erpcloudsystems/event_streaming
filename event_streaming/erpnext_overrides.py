"""
ERPNext refuses to save a transaction against an order that is Closed or On
Hold: a Sales Invoice / Delivery Note against such a Sales Order, a Purchase
Invoice / Purchase Receipt against such a Purchase Order, a Purchase Order
against such a Material Request. At submit it refuses a Closed order once
more, by update_reserved_qty() (Delivery Note, stock-updating Sales Invoice)
and update_ordered_and_reserved_qty() (Purchase Receipt, stock-updating
Purchase Invoice). A Material Request is not closed but Stopped, which a
Purchase Order refuses at submit, by update_requested_qty().

For a document synced in by event_streaming that check is wrong. The producer
already accepted the document while the order was still open; the consumer
only sees the order as Closed because it got there first - typically fetched
by sync_dependencies(), which copies a missing linked document in its
*current* state from the producer, i.e. after it was closed. The sync then
failed with "Sales Order ... is Closed" for a document that is valid where it
was made.

These patches skip only those checks, and only while event_streaming is
applying an update (frappe.flags.in_event_streaming_sync, set in
event_producer.sync()). Documents made on this site run ERPNext's own methods,
untouched. Imported - and so applied - by event_producer.sync() before it
applies any update; if ERPNext is not installed nothing is patched.

Works on ERPNext 15 and 16, which name the checks differently:

- both: SellingController.check_sales_order_on_hold_or_close(),
  SellingController.update_reserved_qty(),
  BuyingController.update_ordered_and_reserved_qty() and
  SubcontractingController.update_requested_qty(), the last one skipped on
  Purchase Order only
- 15: check_on_hold_or_closed_status() of Purchase Order, Purchase Invoice
  and Purchase Receipt, each its own
- 16: BuyingController.check_purchase_order_on_hold_or_close() for Purchase
  Invoice and Purchase Receipt, and
  StockController.check_for_on_hold_or_closed_status(), which Purchase Order
  calls directly for its Material Requests. The latter is skipped on Purchase
  Order only: other documents (Material Request, Subcontracting Receipt) use
  it too.

A check that a later ERPNext renames is not patched: the sync goes on, with
ERPNext's check in force, and tests/test_erpnext_overrides.py fails.
"""

import functools

import frappe
from frappe import _


def in_event_streaming_sync():
	return bool(frappe.flags.in_event_streaming_sync)


def _during_sync(method, replacement):
	"""`replacement` while event_streaming applies an update, else `method`"""

	@functools.wraps(method)
	def wrapper(self, *args, **kwargs):
		if in_event_streaming_sync():
			return replacement(self, *args, **kwargs)
		return method(self, *args, **kwargs)

	wrapper._patched_for_event_streaming_sync = True
	return wrapper


def _skip(self, *args, **kwargs):
	return None


def _throw_if_cancelled(order):
	if order.status == "Cancelled":
		frappe.throw(
			_("{0} {1} is cancelled or closed").format(_(order.doctype), order.name),
			frappe.InvalidStatusError,
		)


def _update_reserved_qty(self):
	# SellingController.update_reserved_qty(), refusing only a Cancelled
	# Sales Order, not a Closed one
	so_map = {}
	for d in self.get("items"):
		if d.so_detail:
			if self.doctype == "Delivery Note" and d.against_sales_order:
				so_map.setdefault(d.against_sales_order, []).append(d.so_detail)
			elif self.doctype == "Sales Invoice" and d.sales_order and self.update_stock:
				so_map.setdefault(d.sales_order, []).append(d.so_detail)

	for so, so_item_rows in so_map.items():
		sales_order = frappe.get_doc("Sales Order", so)
		_throw_if_cancelled(sales_order)
		sales_order.update_reserved_qty(so_item_rows)


def _update_ordered_and_reserved_qty(self):
	# BuyingController.update_ordered_and_reserved_qty(), refusing only a
	# Cancelled Purchase Order, not a Closed one
	po_map = {}
	for d in self.get("items"):
		if self.doctype == "Purchase Receipt" and d.purchase_order:
			po_map.setdefault(d.purchase_order, []).append(d.purchase_order_item)
		elif self.doctype == "Purchase Invoice" and d.purchase_order and d.po_detail:
			po_map.setdefault(d.purchase_order, []).append(d.po_detail)

	for po, po_item_rows in po_map.items():
		purchase_order = frappe.get_doc("Purchase Order", po)
		_throw_if_cancelled(purchase_order)
		purchase_order.update_ordered_qty(po_item_rows)
		if self.get("is_old_subcontracting_flow"):
			purchase_order.update_reserved_qty_for_subcontract()


def _update_requested_qty(self):
	# SubcontractingController.update_requested_qty(), refusing only a
	# Cancelled Material Request, not a Stopped one
	material_request_map = {}
	for d in self.get("items"):
		if d.material_request and d.material_request_item:
			material_request_map.setdefault(d.material_request, []).append(d.material_request_item)

	for mr, mr_item_rows in material_request_map.items():
		material_request = frappe.get_doc("Material Request", mr)
		if self.get("_action") == "submit":
			_throw_if_cancelled(material_request)
		material_request.update_requested_qty(mr_item_rows)


def _patch(cls, name, replacement):
	method = getattr(cls, name, None)
	if method and not getattr(method, "_patched_for_event_streaming_sync", False):
		setattr(cls, name, _during_sync(method, replacement))


def apply():
	try:
		from erpnext.accounts.doctype.purchase_invoice.purchase_invoice import PurchaseInvoice
		from erpnext.buying.doctype.purchase_order.purchase_order import PurchaseOrder
		from erpnext.controllers.buying_controller import BuyingController
		from erpnext.controllers.selling_controller import SellingController
		from erpnext.stock.doctype.purchase_receipt.purchase_receipt import PurchaseReceipt
	except ImportError:
		return

	for cls, name, replacement in (
		(SellingController, "check_sales_order_on_hold_or_close", _skip),
		(SellingController, "update_reserved_qty", _update_reserved_qty),
		(BuyingController, "update_ordered_and_reserved_qty", _update_ordered_and_reserved_qty),
		(PurchaseOrder, "update_requested_qty", _update_requested_qty),
		# ERPNext 15
		(PurchaseOrder, "check_on_hold_or_closed_status", _skip),
		(PurchaseInvoice, "check_on_hold_or_closed_status", _skip),
		(PurchaseReceipt, "check_on_hold_or_closed_status", _skip),
		# ERPNext 16
		(BuyingController, "check_purchase_order_on_hold_or_close", _skip),
		(PurchaseOrder, "check_for_on_hold_or_closed_status", _skip),
	):
		_patch(cls, name, replacement)


apply()
