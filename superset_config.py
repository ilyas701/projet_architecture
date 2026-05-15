import os

SECRET_KEY = os.environ.get('SUPERSET_SECRET_KEY', 'your-secret-key-change-this')

# Database configuration
SQLALCHEMY_DATABASE_URI = 'postgresql://admin:admin@postgres:5432/superset_db'
