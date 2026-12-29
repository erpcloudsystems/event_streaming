# License: MIT. See LICENSE
from contextlib import contextmanager
from unittest import SkipTest
from unittest.mock import patch

import frappe
from frappe.utils import add_days, nowdate

from event_streaming import erpnext_overrides
from event_streaming.tests.utils import IntegrationTestCase

COMPANY = "_Test Event Streaming"
ABBR = "_TES"
WAREHOUSE = f"Stores - {ABBR}"
ITEM = "_Test Event Streaming Item"


@contextmanager
def syncing():
	frappe.flags.in_event_streaming_sync = True
	try:
		yield
	finally:
		frappe.flags.in_event_streaming_sync = False


class TestERPNextOverrides(IntegrationTestCase):
	"""A document linked to a Closed / On Hold order is accepted while
	event_streaming syncs it in, and refused as in plain ERPNext otherwise."""

	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		if "erpnext" not in frappe.get_installed_apps():
			raise SkipTest("ERPNext is not installed")
		make_masters()

	def test_every_check_is_patched(self):
		from erpnext.accounts.doctype.purchase_invoice.purchase_invoice import PurchaseInvoice
		from erpnext.accounts.doctype.sales_invoice.sales_invoice import SalesInvoice
		from erpnext.buying.doctype.purchase_order.purchase_order import PurchaseOrder
		from erpnext.stock.doctype.delivery_note.delivery_note import DeliveryNote
		from erpnext.stock.doctype.material_request.material_request import MaterialRequest
		from erpnext.stock.doctype.purchase_receipt.purchase_receipt import PurchaseReceipt

		def patched(cls, *names):
			return any(
				getattr(getattr(cls, name, None), "_patched_for_event_streaming_sync", False) for name in names
			)

		for cls in (SalesInvoice, DeliveryNote):
			self.assertTrue(patched(cls, "check_sales_order_on_hold_or_close"))
			self.assertTrue(patched(cls, "update_reserved_qty"))
		for cls in (PurchaseInvoice, PurchaseReceipt):
			self.assertTrue(
				patched(cls, "check_on_hold_or_closed_status", "check_purchase_order_on_hold_or_close")
			)
			self.assertTrue(patched(cls, "update_ordered_and_reserved_qty"))
		self.assertTrue(
			patched(PurchaseOrder, "check_on_hold_or_closed_status", "check_for_on_hold_or_closed_status")
		)
		self.assertTrue(patched(PurchaseOrder, "update_requested_qty"))
		self.assertFalse(patched(MaterialRequest, "check_for_on_hold_or_closed_status"))

	def test_applying_twice_does_not_wrap_twice(self):
		from erpnext.controllers.selling_controller import SellingController

		method = SellingController.update_reserved_qty
		erpnext_overrides.apply()
		self.assertIs(SellingController.update_reserved_qty, method)

	def test_sales_invoice(self):
		from erpnext.selling.doctype.sales_order.sales_order import make_sales_invoice

		self.check(make_sales_order, make_sales_invoice)

	def test_sales_invoice_updating_stock(self):
		from erpnext.selling.doctype.sales_order.sales_order import make_sales_invoice

		self.check(make_sales_order, make_sales_invoice, refused_at_submit=True, update_stock=1)

	def test_delivery_note(self):
		from erpnext.selling.doctype.sales_order.sales_order import make_delivery_note

		self.check(make_sales_order, make_delivery_note, refused_at_submit=True)

	def test_purchase_invoice(self):
		from erpnext.buying.doctype.purchase_order.purchase_order import make_purchase_invoice

		self.check(make_purchase_order, make_purchase_invoice)

	def test_purchase_invoice_updating_stock(self):
		from erpnext.buying.doctype.purchase_order.purchase_order import make_purchase_invoice

		self.check(make_purchase_order, make_purchase_invoice, refused_at_submit=True, update_stock=1)

	def test_purchase_receipt(self):
		from erpnext.buying.doctype.purchase_order.purchase_order import make_purchase_receipt

		self.check(make_purchase_order, make_purchase_receipt, refused_at_submit=True)

	def test_purchase_order(self):
		self.check(make_material_request, make_purchase_order_for)

	def test_purchase_order_for_stopped_material_request(self):
		material_request = make_material_request()
		doc = make_purchase_order_for(material_request.name)
		doc.insert()
		material_request.update_status("Stopped")

		frappe.db.savepoint("before_submit")
		with self.assertRaises(frappe.InvalidStatusError):
			frappe.get_doc(doc.doctype, doc.name).submit()
		frappe.db.rollback(save_point="before_submit")

		with syncing():
			frappe.get_doc(doc.doctype, doc.name).submit()
		self.assertEqual(frappe.db.get_value(doc.doctype, doc.name, "docstatus"), 1)

	def test_cancelled_order_is_refused_during_sync(self):
		from erpnext.buying.doctype.purchase_order.purchase_order import make_purchase_receipt
		from erpnext.selling.doctype.sales_order.sales_order import make_delivery_note

		for make_order, make, method in (
			(make_sales_order, make_delivery_note, "update_reserved_qty"),
			(make_purchase_order, make_purchase_receipt, "update_ordered_and_reserved_qty"),
			(make_material_request, make_purchase_order_for, "update_requested_qty"),
		):
			order = make_order()
			doc = make(order.name)
			order.db_set("status", "Cancelled")
			doc._action = "submit"
			with syncing(), self.assertRaises(frappe.InvalidStatusError):
				getattr(doc, method)()

	def test_order_fetched_as_a_dependency_keeps_its_row_names(self):
		from event_streaming.event_streaming.doctype.event_producer.event_producer import insert_synced_doc

		order = make_sales_order()
		data = frappe.parse_json(order.as_json())
		data.update({"name": "_Test Synced Order", "docstatus": 1})
		for table in ("items", "payment_schedule"):
			for row in data[table]:
				row.update({"name": f"synced-{row['name']}", "parent": data["name"], "docstatus": 0})
		synced = insert_synced_doc(frappe.get_doc(data), set_name=data["name"])

		self.assertEqual(synced.docstatus, 1)
		self.assertTrue(frappe.db.exists("Sales Order Item", f"synced-{order.items[0].name}"))

	def check(self, make_order, make, refused_at_submit=False, **values):
		for status in ("Closed", "On Hold"):
			with self.subTest(status=status):
				order = make_order()
				# made while the order was open, as on the producer
				local, synced = (self.prepare(make(order.name), values) for _ in range(2))
				frappe.db.set_value(order.doctype, order.name, "status", status)

				self.assertRefused(order, status, local.insert)

				with syncing():
					synced.insert()
				if status == "Closed" and refused_at_submit:
					frappe.db.savepoint("before_submit")
					self.assertRefused(order, status, frappe.get_doc(synced.doctype, synced.name).submit)
					frappe.db.rollback(save_point="before_submit")
				with syncing():
					synced = frappe.get_doc(synced.doctype, synced.name)
					synced.submit()
				self.assertEqual(frappe.db.get_value(synced.doctype, synced.name, "docstatus"), 1)

	def prepare(self, doc, values):
		doc.update(values)
		for row in doc.items:
			if row.meta.has_field("warehouse") and not row.get("warehouse"):
				row.warehouse = WAREHOUSE
		if doc.meta.has_field("bill_no"):
			doc.bill_no = frappe.generate_hash(length=8)
		return doc

	def assertRefused(self, order, status, action):
		with self.assertRaises(frappe.ValidationError) as error:
			action()
		message = str(error.exception)
		self.assertIn(order.name, message)
		self.assertIn("closed" if status == "Closed" else "on hold", message.lower())


def make_masters():
	if not frappe.db.exists("Company", COMPANY):
		# the default tax templates are not needed, and can't be made on a site
		# with its own mandatory fields on them
		with patch("erpnext.setup.doctype.company.company.setup_taxes_and_charges"):
			frappe.get_doc(
				doctype="Company",
				company_name=COMPANY,
				abbr=ABBR,
				default_currency="EGP",
				country="Egypt",
				chart_of_accounts="Standard",
			).insert()
	if not frappe.db.exists("Item", ITEM):
		frappe.get_doc(
			doctype="Item",
			item_code=ITEM,
			item_group=leaf("Item Group"),
			stock_uom="Nos",
			is_stock_item=1,
			valuation_rate=10,
		).insert()
	if not frappe.db.exists("Customer", {"customer_name": COMPANY}):
		frappe.get_doc(
			doctype="Customer",
			customer_name=COMPANY,
			customer_group=leaf("Customer Group"),
			territory=leaf("Territory"),
			default_currency="EGP",
		).insert()
	if not frappe.db.exists("Supplier", {"supplier_name": COMPANY}):
		frappe.get_doc(
			doctype="Supplier",
			supplier_name=COMPANY,
			supplier_group=leaf("Supplier Group"),
			default_currency="EGP",
		).insert()

	stock = frappe.new_doc("Stock Entry")
	stock.update({"stock_entry_type": "Material Receipt", "purpose": "Material Receipt", "company": COMPANY})
	stock.append("items", {"item_code": ITEM, "qty": 100, "t_warehouse": WAREHOUSE, "basic_rate": 10})
	stock.insert()
	stock.submit()


def leaf(doctype):
	return frappe.db.get_value(doctype, {"is_group": 0})


def make_order(doctype, **values):
	doc = frappe.new_doc(doctype)
	doc.update({"company": COMPANY, "currency": "EGP", "conversion_rate": 1, **values})
	doc.append(
		"items",
		{
			"item_code": ITEM,
			"qty": 1,
			"rate": 10,
			"warehouse": WAREHOUSE,
			"delivery_date": add_days(nowdate(), 1),
			"schedule_date": add_days(nowdate(), 1),
		},
	)
	doc.insert()
	doc.submit()
	return doc


def make_sales_order():
	return make_order(
		"Sales Order",
		customer=frappe.db.get_value("Customer", {"customer_name": COMPANY}),
		delivery_date=add_days(nowdate(), 1),
	)


def make_purchase_order():
	return make_order(
		"Purchase Order",
		supplier=frappe.db.get_value("Supplier", {"supplier_name": COMPANY}),
		schedule_date=add_days(nowdate(), 1),
	)


def make_material_request():
	return make_order(
		"Material Request", material_request_type="Purchase", schedule_date=add_days(nowdate(), 1)
	)


def make_purchase_order_for(material_request):
	from erpnext.stock.doctype.material_request.material_request import make_purchase_order

	doc = make_purchase_order(material_request)
	doc.supplier = frappe.db.get_value("Supplier", {"supplier_name": COMPANY})
	doc.schedule_date = add_days(nowdate(), 1)
	for row in doc.items:
		row.rate = 10
		row.schedule_date = doc.schedule_date
	return doc
