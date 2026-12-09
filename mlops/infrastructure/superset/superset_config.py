"""Minimal Superset config for SmartCommerce Compose (PROPOSED).

Dashboard content and governance catalog remain out of scope for étape 3.8.
SQLALCHEMY_DATABASE_URI is provided by the container environment.
"""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SQLALCHEMY_DATABASE_URI"]

# Single-process friendly defaults for limited RAM demos.
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,
}

ROW_LIMIT = 10000
SUPERSET_WEBSERVER_PORT = 8088
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False
