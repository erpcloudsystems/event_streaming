try:
	from frappe.tests import IntegrationTestCase
except ImportError:
	# Frappe 15
	from frappe.tests.utils import FrappeTestCase as IntegrationTestCase

__all__ = ["IntegrationTestCase"]
