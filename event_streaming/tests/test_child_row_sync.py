# License: MIT. See LICENSE
from unittest import SkipTest
from unittest.mock import patch

import frappe
from frappe.frappeclient import FrappeException

from event_streaming.event_streaming.doctype.event_producer.event_producer import (
	set_insert,
	set_update,
)
from event_streaming.tests import test_erpnext_overrides as masters
from event_streaming.tests.utils import IntegrationTestCase


class FakeProducer:
	"""A producer site that has only `docs`. Like a real one, it answers a
	request for a child row it doesn't have with an error."""

	def __init__(self, *docs):
		self.docs = {(doc["doctype"], doc["name"]): doc for doc in docs}
		self.requested = []

	def get_doc(self, doctype, name):
		self.requested.append((doctype, name))
		if (doctype, name) not in self.docs:
			raise FrappeException(f"Please specify a valid parent DocType for {doctype}")
		return dict(self.docs[(doctype, name)])


class TestChildRowSync(IntegrationTestCase):
	"""Child rows that don't exist on the producer under the same name must
	not stop an update, and links missing here are still fetched."""

	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		if "erpnext" not in frappe.get_installed_apps():
			raise SkipTest("ERPNext is not installed")
		masters.make_masters()

	def setUp(self):
		# dependencies are committed one by one; keep the test data out of the site
		commit = patch.object(frappe.db, "commit")
		commit.start()
		self.addCleanup(commit.stop)

	def test_cancel(self):
		from erpnext.selling.doctype.sales_order.sales_order import (
			make_delivery_note,
			make_sales_invoice,
		)

		for make in (None, make_delivery_note, make_sales_invoice):
			with self.subTest(make=make and make.__name__):
				doc = make_taxed_order()
				if make:
					doc = make(doc.name)
					doc.insert()
					doc.submit()

				producer = FakeProducer()
				with masters.syncing():
					set_update(
						make_update(doc, {"changed": {"docstatus": 2, "status": "Cancelled"}}),
						producer,
					)
				self.assertEqual(frappe.db.get_value(doc.doctype, doc.name, "docstatus"), 2)
				self.assertEqual(producer.requested, [])

	def test_draft_with_rebuilt_item_wise_tax_details(self):
		order = make_taxed_order(submit=False)
		if not order.meta.has_field("item_wise_tax_details"):
			self.skipTest("ERPNext 15 has no Item Wise Tax Detail")

		self.assertEqual(len(order.item_wise_tax_details), 1)
		added = []
		for row in order.item_wise_tax_details:
			row = frappe.parse_json(frappe.as_json(row.as_dict()))
			row["name"] = f"remote-{row['name']}"
			added.append(row)
		set_update(
			make_update(
				order,
				{
					"changed": {"po_no": "PO-1"},
					"added": {"item_wise_tax_details": added},
					"removed": {"item_wise_tax_details": ["not-on-this-site"]},
				},
			),
			FakeProducer(),
		)
		order.reload()
		self.assertEqual(order.po_no, "PO-1")
		self.assertEqual(len(order.item_wise_tax_details), 1)

	def test_removed_row_that_is_not_here_is_skipped(self):
		order = make_taxed_order()
		set_update(
			make_update(order, {"changed": {"letter_head": None}, "removed": {"items": ["not-on-this-site"]}}),
			FakeProducer(),
		)
		order.reload()
		self.assertEqual(len(order.items), 1)

	def test_missing_link_of_a_child_row_is_fetched(self):
		item = frappe.copy_doc(frappe.get_doc("Item", masters.ITEM))
		item = frappe.parse_json(frappe.as_json(item.as_dict()))
		item.update({"name": "_Test Remote Item", "item_code": "_Test Remote Item", "item_name": "Remote"})

		order = frappe.parse_json(make_taxed_order().as_json())
		order.update({"name": "_Test Remote Order", "docstatus": 1})
		for df in frappe.get_meta("Sales Order").get_table_fields():
			for row in order.get(df.fieldname) or []:
				row.update({"name": f"remote-{row['name']}", "parent": order["name"], "docstatus": 1})
		order["items"][0]["item_code"] = item["name"]

		producer = FakeProducer(item)
		set_insert(make_update(frappe._dict(order), order), producer, "http://producer")

		self.assertEqual(producer.requested, [("Item", item["name"])])
		self.assertEqual(frappe.db.get_value("Sales Order", order["name"], "docstatus"), 1)


def make_update(doc, data):
	return frappe._dict(ref_doctype=doc.doctype, docname=doc.name, use_same_name=1, data=data)


def make_taxed_order(submit=True):
	order = frappe.copy_doc(masters.make_sales_order())
	order.docstatus = 0  # copy_doc() keeps it during tests
	order.append(
		"taxes",
		{
			"charge_type": "On Net Total",
			"account_head": frappe.db.get_value(
				"Account", {"company": masters.COMPANY, "is_group": 0, "root_type": "Liability"}
			),
			"description": "VAT",
			"rate": 14,
		},
	)
	order.insert()
	if submit:
		order.submit()
	return order
